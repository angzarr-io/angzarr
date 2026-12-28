//! A host's [`Time`] on tokio: on the host's tokio timer, with no thread of
//! its own, its randomness the host's when handed, its instants the system
//! clock's, and what has passed on it tokio's count.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime};

use angzarr_embedded::angzarr_ports::memory::MemoryStore;
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::{CommandHandlerService, ProjectorService};
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::v1::{
    command_page, component_descriptor, handler_result, AggregateDescriptor, ClientProvenance,
    CommandBook, CommandDescriptor, CommandPage, ComponentDescriptor, Cover, StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, Registry, Time, Timestamp};

use super::{instant_of, TokioTime};
use crate::described::Described as _;
use crate::App;

/// The threads this process runs now, as the kernel sees them
/// (`/proc/self/task`): the seam a wait that starts a thread shows in. A
/// test counting them runs alone in its process ([`crate::alone`]).
fn threads() -> usize {
    crate::disk::entries("/proc/self/task")
        .expect("procfs lists this process's threads")
        .len()
}

/// Poll `future` once, with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// A runtime as a host builds one: one thread, its clock paused, so the
/// tests move time themselves and never wait on the wall clock.
fn paused() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

/// Why: the kernel waits on every HandleSync that a projector does not
/// answer at once (up to 30 s) and on every retry's backoff; a wait that
/// started an OS thread each would leave a host under load with hundreds of
/// sleeping threads (findings F8, F9). A hundred waits pending at once start
/// no thread, and each completes once the host's clock has passed it.
#[cfg(target_os = "linux")]
#[test]
fn waits_pending_together_start_no_thread_and_end_on_the_hosts_clock() {
    let test = concat!(
        module_path!(),
        "::waits_pending_together_start_no_thread_and_end_on_the_hosts_clock"
    );
    crate::alone::alone(test, waits_pending_together);
}

/// The waits of [`waits_pending_together_start_no_thread_and_end_on_the_hosts_clock`],
/// in its own process.
fn waits_pending_together() {
    let runtime = paused();
    let wait = TokioTime::new();
    runtime.block_on(async {
        let before = threads();
        let mut waits: Vec<_> = (0..100)
            .map(|_| wait.sleep(Duration::from_secs(30)))
            .collect();
        for pending in &mut waits {
            assert!(poll_once(pending.as_mut()).is_pending(), "not yet due");
        }
        assert_eq!(threads(), before, "no thread was started for a wait");
        tokio::time::advance(Duration::from_secs(30)).await;
        for done in &mut waits {
            assert!(
                poll_once(done.as_mut()).is_ready(),
                "due on the host's clock"
            );
        }
    });
}

/// Why: a wait counts from when it is made, not from when it is first
/// polled: what is held has its delay armed when it fails and may be
/// polled only once other work is done, so a wait that started at its first
/// poll would wait longer than its delay. A wait
/// made, then polled only once its delay has passed on the host's clock,
/// is done at that first poll.
#[test]
fn a_wait_polled_first_after_its_delay_is_done_at_once() {
    let runtime = paused();
    let wait = TokioTime::new();
    runtime.block_on(async {
        let mut made = wait.sleep(Duration::from_secs(5));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(
            poll_once(made.as_mut()).is_ready(),
            "the delay passed since the wait was made"
        );
    });
}

/// Why: a supervisor measures a child's grace, and a call its deadline, by
/// what has passed on the host's time: tokio's count, the one its sleeps end
/// on, so a paused test runtime moves both exactly, and a system clock that is
/// set neither. A clone goes on counting from the same moment.
#[test]
fn what_has_passed_is_what_the_runtime_has_counted() {
    let runtime = paused();
    runtime.block_on(async {
        let time = TokioTime::new();
        tokio::time::advance(Duration::from_secs(7)).await;
        assert_eq!(time.steady(), Duration::from_secs(7));
        assert_eq!(time.clone().steady(), Duration::from_secs(7));
    });
}

/// Why: what is recorded, and what an alarm is due by, is compared with the
/// computer's clock, which is set, and runs on while the computer sleeps and
/// tokio's count stands still. The runtime's clock here is an hour ahead of
/// the computer's; the instant read is the computer's.
#[test]
fn the_instant_read_is_the_computers_whatever_the_runtime_has_counted() {
    let runtime = paused();
    runtime.block_on(async {
        let time = TokioTime::new();
        tokio::time::advance(Duration::from_secs(3_600)).await;
        let before = instant_of(SystemTime::now());
        let read = time.now();
        let after = instant_of(SystemTime::now());
        assert!(
            before <= read && read <= after,
            "{before:?} {read:?} {after:?}"
        );
    });
}

/// Why: jitter keeps many failed calls from retrying together, so its
/// randomness must be real on every host; a host whose own (or whose
/// platform's) the default cannot draw hands its own (finding F28), and
/// the kernel's draws are then the host's.
#[test]
fn a_hosts_randomness_is_what_the_wait_draws() {
    let draws = [0.25, 0.75];
    let next = std::sync::atomic::AtomicUsize::new(0);
    let wait = TokioTime::drawing(Arc::new(move || {
        draws[next.fetch_add(1, std::sync::atomic::Ordering::SeqCst) % 2]
    }));
    assert_eq!([wait.draw(), wait.draw(), wait.draw()], [0.25, 0.75, 0.25]);
}

/// Why: without the host's randomness the default draws std's keyed
/// hasher, uniform in `[0, 1)` and not one value over and over.
#[test]
fn by_default_the_wait_draws_uniform_values_in_the_unit_interval() {
    let wait = TokioTime::default();
    let draws: Vec<f64> = (0..500).map(|_| wait.draw()).collect();
    assert!(draws.iter().all(|d| (0.0..1.0).contains(d)), "{draws:?}");
    let distinct: std::collections::BTreeSet<u64> = draws.iter().map(|d| d.to_bits()).collect();
    assert!(distinct.len() > 450, "{}", distinct.len());
}

const MET: &str = "/test.meet.v1.Met";

fn cover() -> Cover {
    Cover {
        aggregate: "meeting".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    }
}

fn meet() -> CommandBook {
    CommandBook {
        cover: Some(cover()),
        page: Some(CommandPage {
            payload: Some(Any {
                type_url: "/test.meet.v1.Meet".to_string(),
                value: Default::default(),
            }),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            command_id: Some(Uuid::from_bytes([1; 16])),
            ..CommandPage::default()
        }),
    }
}

/// An aggregate deciding [`MET`] for every command.
struct Meeting;

impl CommandHandlerService for Meeting {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::HandleResponse {
                answer: Some(cpb::handle_response::Answer::Accepted(cpb::Accepted {
                    events: vec![Any {
                        type_url: MET.to_string(),
                        value: Default::default(),
                    }],
                    state: None,
                })),
                rules_version: "1.0.0".to_string(),
                serialization: None,
            })
        })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move { unreachable!("the meeting takes no facts") })
    }
}

/// The meeting as its descriptor lists it: `Meet`, emitting [`MET`], so
/// the kernel's declaration check accepts what it decides.
fn meeting_descriptor() -> ComponentDescriptor {
    ComponentDescriptor {
        name: "meeting".to_string(),
        rules_version: "1.0.0".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "meeting".to_string(),
            state: Some(StateDescriptor {
                type_name: "test.meeting.v1.State".to_string(),
            }),
            commands: vec![CommandDescriptor {
                type_name: "test.meet.v1.Meet".to_string(),
                emits: vec![MET[1..].to_string()],
                ..CommandDescriptor::default()
            }],
            ..AggregateDescriptor::default()
        })),
    }
}

/// A projector that never answers: what a remote one still working is.
struct Silent;

impl ProjectorService for Silent {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { std::future::pending().await })
    }
}

impl crate::described::Named for Silent {
    fn name(&self) -> &str {
        "silent"
    }
}

/// Why: the App waits on the time that its host gave it, here the host's
/// runtime's (finding F9): a HandleSync whose projector has not
/// answered is failed once the SIMPLE deadline (30 s) has passed on the
/// host's clock, started no thread, and is never held past it. The host's
/// clock here is paused, so only a wait on its timer can see 30 s pass; one
/// on a thread of its own is still sleeping when the host's clock reaches a
/// minute.
#[cfg(target_os = "linux")]
#[test]
fn an_apps_simple_call_is_timed_on_the_hosts_clock_with_no_thread() {
    let test = concat!(
        module_path!(),
        "::an_apps_simple_call_is_timed_on_the_hosts_clock_with_no_thread"
    );
    crate::alone::alone(test, an_apps_simple_call_timed);
}

/// The call of [`an_apps_simple_call_is_timed_on_the_hosts_clock_with_no_thread`],
/// in its own process.
fn an_apps_simple_call_timed() {
    let runtime = paused();
    runtime.block_on(async {
        let mut registry = Registry::new();
        registry
            .command_handler("meeting", Meeting, meeting_descriptor())
            .unwrap();
        registry.handler_projector(&["meeting"], Silent).unwrap();
        let app = App::builder(
            Arc::new(MemoryStore::new()),
            registry,
            crate::TokioTime::new(),
        )
        .spawn_on(crate::counted::current())
        .start()
        .await
        .expect("the app starts");
        let before = threads();
        let projectors = ["silent".to_string()];
        let mut call = std::pin::pin!(app.handle_sync(meet(), &projectors));
        assert!(
            poll_once(call.as_mut()).is_pending(),
            "the projector is silent"
        );
        assert_eq!(threads(), before, "no thread was started for the deadline");
        let handled = tokio::select! {
            handled = call => handled,
            () = tokio::time::sleep(Duration::from_secs(60)) => {
                panic!("the deadline was not timed on the host's clock")
            }
        };
        let handled = handled.expect("handled").accepted().expect("accepted");
        let result = &handled.results[0];
        assert!(
            matches!(result.outcome, Some(handler_result::Outcome::Failed(_))),
            "the deadline passed: {result:?}"
        );
    });
}

/// Why: the one clock that reads std's wall clock makes the same instant of it,
/// and one before the epoch is the epoch.
#[test]
fn a_system_time_is_the_same_instant() {
    let system = SystemTime::UNIX_EPOCH + Duration::new(1_793_000_000, 7);
    assert_eq!(instant_of(system), Timestamp::constant(1_793_000_000, 7));
    let before = SystemTime::UNIX_EPOCH - Duration::from_secs(1);
    assert_eq!(instant_of(before), Timestamp::UNIX_EPOCH);
    let far = SystemTime::UNIX_EPOCH + Duration::from_secs(1 << 40);
    assert_eq!(instant_of(far), Timestamp::MAX);
}
