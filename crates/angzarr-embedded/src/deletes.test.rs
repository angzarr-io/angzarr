//! A stream's delete, through the kernel: what the mark says, and what is left.

use std::sync::Arc;

use crate::angzarr_router::error::Code;
use crate::toys::prelude::*;
use crate::toys::{at, cover, opened, registry};
use crate::v1::DeleteStreamRequest;
use crate::{log, Kernel, Settings, WireTime};

/// The account 1 with its two events, and a kernel over `settings`' of them.
fn kept(settings: impl FnOnce(Settings) -> Settings) -> (MemoryStore, Kernel) {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    (store, Kernel::new(settings(Settings::new(registry))))
}

/// A person's request, `id` its own, for the account 1 to go.
fn asks(id: u8) -> DeleteStreamRequest {
    DeleteStreamRequest {
        stream: Some(cover("account", 1)),
        request_id: Some(crate::v1::Uuid::from_bytes([id; 16])),
        ..DeleteStreamRequest::default()
    }
}

/// Why (C-2281, C-2257, ruling 440): a request that does not say who asks for
/// what, one for a stream that is not kept here, one for a trial, of which nothing is
/// there and "deleted" would say that it is gone, and one whose
/// answer is to wait for handlers, which is not built, each remove nothing. In
/// every build.
#[test]
fn a_request_that_is_wrong_removes_nothing_and_says_what_is() {
    let (store, kernel) = kept(|settings| settings);
    let before = pages(&store, &cover("account", 1));
    let short = Some(crate::v1::Uuid {
        value: vec![1, 2].into(),
    });
    let of = |cover: crate::v1::Cover| DeleteStreamRequest {
        stream: Some(cover),
        ..asks(9)
    };
    let malformed = "angzarr-embedded-malformed-delete";
    let rows = [
        (
            DeleteStreamRequest {
                request_id: None,
                ..asks(9)
            },
            (Code::InvalidArgument, malformed, "request_id"),
        ),
        (
            DeleteStreamRequest {
                request_id: short.clone(),
                ..asks(9)
            },
            (Code::InvalidArgument, malformed, "request_id"),
        ),
        (
            DeleteStreamRequest {
                correlation_id: short.clone(),
                ..asks(9)
            },
            (Code::InvalidArgument, malformed, "correlation_id"),
        ),
        (
            DeleteStreamRequest {
                stream: None,
                ..asks(9)
            },
            (Code::InvalidArgument, malformed, "stream"),
        ),
        // As a command that a handler sent: what led to it must be an event.
        (
            DeleteStreamRequest {
                produced: Some(crate::v1::Produced {
                    component: "closing".to_string(),
                    ..Default::default()
                }),
                ..asks(9)
            },
            (Code::InvalidArgument, malformed, "produced"),
        ),
        (
            of(crate::v1::Cover {
                root: short,
                ..cover("account", 1)
            }),
            (Code::InvalidArgument, malformed, "stream"),
        ),
        (
            of(crate::v1::Cover {
                edition: Some("what-if".to_string()),
                ..cover("account", 1)
            }),
            (
                Code::InvalidArgument,
                "angzarr-embedded-malformed-unknown-edition",
                "",
            ),
        ),
        (
            of(cover("nobodys", 1)),
            (
                Code::InvalidArgument,
                "angzarr-embedded-malformed-unknown-aggregate",
                "",
            ),
        ),
        (
            DeleteStreamRequest {
                handlers: vec!["OrderSummary".to_string()],
                ..asks(9)
            },
            (
                Code::Unimplemented,
                "angzarr-embedded-delete-waits-unwritten",
                "",
            ),
        ),
    ];
    for (request, (code, key, field)) in rows {
        let refused = kernel.delete_stream(&store, &request).ready();
        let refused = refused.expect_err(field);
        assert_eq!((refused.code, &*refused.key), (code, key), "{request:?}");
        let named = refused.args.get("field").map_or("", |field| field);
        assert_eq!(named, field, "{request:?}");
        assert_eq!(pages(&store, &cover("account", 1)), before);
    }
}

#[cfg(feature = "delete")]
mod deleted {
    use super::*;
    use crate::payload::Payload as _;
    use crate::toys::{Edit as _, Fed};
    use crate::v1::{event_meta::Causation, EventMeta, RequestCause, Sequence, Uuid};
    use angzarr_ports::faulty::{At, FaultyStore};
    use angzarr_ports::tombstone;
    use angzarr_proto_transport_distributed::v1::delete_stream_response::Outcome;
    use coded_diagnostic::Diagnostic as _;

    /// Why (C-1722): one call deletes one stream, and only the one that the
    /// caller expected; asked again, whatever it expects, it is deleted.
    #[test]
    fn a_stream_is_deleted_unless_it_has_moved_on_or_never_was() {
        let (store, kernel) = kept(|settings| settings);
        let stream = cover("account", 1);
        let before = pages(&store, &stream);
        let expecting = |expected| DeleteStreamRequest {
            expected_sequence: Some(Sequence::at(expected)),
            ..asks(7)
        };
        let answered = |request: &DeleteStreamRequest| {
            let answer = kernel.delete_stream(&store, request).ready();
            answer.expect("answered").outcome.expect("an outcome")
        };

        let Outcome::MovedOn(moved) = answered(&expecting(1)) else {
            panic!("it has moved on");
        };
        assert_eq!(moved.next_sequence, Some(Sequence::at(2)));
        assert_eq!(pages(&store, &stream), before);

        assert!(matches!(answered(&expecting(2)), Outcome::Deleted(_)));
        let left = pages(&store, &stream);
        assert_eq!(left.len(), 1, "the mark");
        for again in [asks(8), expecting(2), expecting(5)] {
            assert!(matches!(answered(&again), Outcome::Deleted(_)));
            assert_eq!(pages(&store, &stream), left, "one mark, the first");
        }

        let never = DeleteStreamRequest {
            stream: Some(cover("account", 9)),
            ..asks(7)
        };
        assert!(matches!(answered(&never), Outcome::NoSuchStream(_)));
        assert_eq!(pages(&store, &cover("account", 9)), []);
    }

    /// Why (C-2575, ruling 774): what a component recorded that was taken out must not stay
    /// for ever. But nothing here has its aggregate's name, so a name that was mistyped
    /// must not read as a stream that is gone. A handler's delete, here or in another
    /// process, names the aggregate of a component: there it is a mistake.
    #[test]
    fn a_stream_of_an_aggregate_that_nobody_has_any_more_is_deleted_if_it_is_there() {
        let (store, _) = kept(|settings| settings);
        let now = Kernel::new(Settings::new(Arc::new(crate::Registry::new())));
        let stream = cover("account", 1);
        let before = pages(&store, &stream);
        let of = |stream| DeleteStreamRequest {
            stream: Some(stream),
            ..asks(7)
        };
        let from_a_handler = DeleteStreamRequest {
            produced: Some(crate::v1::Produced {
                causation: Some(crate::v1::EventRef {
                    stream: Some(cover("order", 4)),
                    sequence: Some(Sequence::at(6)),
                }),
                component: "closing".to_string(),
                depth: 4,
            }),
            ..asks(7)
        };
        for wrong in [
            of(cover("acount", 1)),
            of(cover("account", 9)),
            from_a_handler,
        ] {
            let refused = now.delete_stream(&store, &wrong).ready();
            let refused = refused.expect_err("nobody has it");
            let unknown = "angzarr-embedded-malformed-unknown-aggregate";
            assert_eq!(
                (refused.code, &*refused.key),
                (Code::InvalidArgument, unknown)
            );
            assert_eq!(pages(&store, &stream), before);
        }

        let answered = |request: &DeleteStreamRequest| {
            let answer = now.delete_stream(&store, request).ready();
            answer.expect("answered").outcome.expect("an outcome")
        };
        let elsewhere = DeleteStreamRequest {
            expected_sequence: Some(Sequence::at(1)),
            ..asks(7)
        };
        assert!(matches!(answered(&elsewhere), Outcome::MovedOn(_)));
        for _ in 0..2 {
            assert!(matches!(answered(&asks(7)), Outcome::Deleted(_)));
            assert!(matches!(&pages(&store, &stream)[..], [mark] if tombstone::is(mark)));
        }
    }

    /// Why (C-2576): an aggregate that moved to another process is not given up. A store
    /// that two share, or that is from before the move, still holds its streams here.
    #[test]
    fn a_stream_of_an_aggregate_that_another_process_has_is_not_deleted_here() {
        let (store, _) = kept(|settings| settings);
        let mut moved = crate::Registry::new();
        let there = crate::Remote::new(crate::toys::Elsewhere);
        moved.remote("account", there).unwrap();
        let kernel = Kernel::new(Settings::new(Arc::new(moved)));
        let before = pages(&store, &cover("account", 1));
        let refused = kernel.delete_stream(&store, &asks(7)).ready();
        let refused = refused.expect_err("its owner is elsewhere");
        let unknown = "angzarr-embedded-malformed-unknown-aggregate";
        assert_eq!(
            (refused.code, &*refused.key),
            (Code::InvalidArgument, unknown)
        );
        assert_eq!(pages(&store, &cover("account", 1)), before);
    }

    /// Why (C-1903): who looks for a stream that is gone finds in the log that
    /// it was deleted on request, and what every other request came to.
    #[test]
    fn each_request_is_told_in_the_log_once() {
        let (store, kernel) = kept(|settings| settings);
        let logged = crate::testing::Logged::new();
        let unnamed = DeleteStreamRequest {
            request_id: None,
            ..asks(7)
        };
        for request in [unnamed, asks(7)] {
            let call = kernel.delete_stream(&store, &request);
            let _answered = logged.during(call).ready();
        }
        let acts = logged.of(log::ACTS);
        let said = |field| -> Vec<_> { acts.iter().map(|act| act.field(field)).collect() };
        assert_eq!(said(log::ACT), [Some(log::DELETE_STREAM); 2]);
        let malformed = "angzarr-embedded-malformed-delete";
        assert_eq!(said(log::OUTCOME), [Some(malformed), Some("deleted: 1")]);
        let asked = crate::error::cover_text(&cover("account", 1));
        assert_eq!(said(log::ASKED), [Some(&*asked); 2]);
    }

    /// Why (C-2280): the request is the delete's cause, by the id that its
    /// caller gave it, and what follows carries the correlation it asked for,
    /// else that id.
    #[test]
    fn a_persons_delete_names_its_request_and_carries_its_correlation() {
        let other = Uuid::from_bytes([4; 16]);
        for (asked, carried) in [
            (None, Uuid::from_bytes([3; 16])),
            (Some(other.clone()), other),
        ] {
            let (store, kernel) = kept(|settings| settings);
            let request = DeleteStreamRequest {
                correlation_id: asked,
                ..asks(3)
            };
            let answer = kernel.delete_stream(&store, &request).ready();
            answer.expect("deleted");
            let mark = pages(&store, &cover("account", 1)).remove(0);
            let meta = mark.meta.expect("meta");
            assert_eq!(meta.correlation_id, Some(carried));
            let request_id = request.request_id;
            let request = Causation::Request(RequestCause { request_id });
            assert_eq!(meta.causation, Some(request));
            assert_eq!(meta.rules_version, "");
        }
    }

    /// Why (C-2313): the coordinator of another process's handler says which event led
    /// to its delete, and how many hops the chain has. Whoever looks for why the stream
    /// is gone finds that event, as after a delete here, and the hops go on.
    #[test]
    fn a_handlers_delete_from_another_process_names_the_event_it_answers() {
        use crate::v1::{command_cause, CommandCause, EventRef, Produced};
        let (store, kernel) = kept(|settings| settings);
        let produced = Produced {
            causation: Some(EventRef {
                stream: Some(cover("order", 4)),
                sequence: Some(Sequence::at(6)),
            }),
            component: "closing".to_string(),
            depth: 4,
        };
        let request = DeleteStreamRequest {
            produced: Some(produced.clone()),
            ..asks(3)
        };
        let answer = kernel.delete_stream(&store, &request).ready();
        answer.expect("deleted");
        let mark = pages(&store, &cover("account", 1)).remove(0);
        let meta = mark.meta.expect("meta");
        let cause = Causation::Command(CommandCause {
            command_id: request.request_id,
            provenance: Some(command_cause::Provenance::Produced(produced)),
        });
        assert_eq!(meta.causation, Some(cause));
    }

    /// Why: a stream on which something is recorded each time it is to go must
    /// not hold its caller for ever, and nothing may say that it is gone.
    #[test]
    fn a_delete_that_always_loses_the_race_is_given_up() {
        let (store, kernel) = kept(|settings| settings);
        let store = angzarr_ports::faulty::FaultyStore::new(store);
        store.fail(std::iter::repeat_n(
            angzarr_ports::faulty::Fault::Conflict,
            1000,
        ));
        let refused = kernel.delete_stream(&store, &asks(7)).ready();
        let refused = refused.expect_err("given up");
        assert_eq!(refused.key, "ANGZARR_REASON_RETRY_CAP_EXHAUSTED");
        assert_eq!(pages(store.inner(), &cover("account", 1)).len(), 2);
    }

    /// Why (C-2280): whoever finds a stream gone asks who had it deleted, and
    /// when. The mark names the request as its cause, carries it as its correlation,
    /// says the kernel's time, and names no version of
    /// the business logic, which decided nothing.
    #[test]
    fn the_mark_says_what_the_delete_was_asked_by_and_when() {
        let clock = Arc::new(crate::toys::Clock::at(40));
        let (store, kernel) = kept(|settings| settings.time_with(clock));
        let (stream, now) = (cover("account", 1), at(40));
        crate::toys::deletes(&kernel, &store, &stream, 2).ready();
        let request = || Some(crate::toys::command_id(40));
        let meta = EventMeta {
            causation: Some(Causation::Request(RequestCause {
                request_id: request(),
            })),
            correlation_id: request(),
            recorded_at: Some(WireTime::of(now)),
            rules_version: String::new(),
        };
        let mark = angzarr_ports::tombstone::page(2, meta);
        assert_eq!(pages(&store, &stream), [mark]);
    }

    /// Why (EventMeta.recorded_at): a stream's times never go back, whatever the
    /// clock of the one who deletes it reads.
    #[test]
    fn the_mark_is_recorded_no_earlier_than_the_event_before_it() {
        let clock = Arc::new(crate::toys::Clock::at(1));
        let (store, kernel) = kept(|settings| settings.time_with(clock));
        let stream = cover("account", 1);
        let times = || {
            let last = pages(&store, &stream).pop().expect("an event");
            last.meta.expect("meta").recorded_at
        };
        let last = times();
        crate::toys::deletes(&kernel, &store, &stream, 2).ready();
        assert_eq!(times(), last);
    }

    /// Why (the bus's "Deletes"): a state kept in memory is made of the events
    /// that were to go, and a broker's readers are told of the delete as of any
    /// event.
    #[test]
    fn what_memory_kept_of_the_stream_goes_and_the_mark_is_published() {
        let cache = crate::StateCache::new(64 * 1024);
        let published = Arc::new(Published::default());
        let (store, kernel) = kept(|settings| {
            let settings = settings.state_cache(cache.clone());
            settings.publish_to(published.clone())
        });
        let stream = cover("account", 1);
        let state = angzarr_ports::contract::snapshot(1, "v2");
        cache.put(&stream, &state, None, cache.began());
        crate::toys::deletes(&kernel, &store, &stream, 2).ready();
        assert_eq!(cache.held(), 0);
        assert_eq!(
            *published.0.lock().unwrap(),
            [(stream, pages(&store, &cover("account", 1)))]
        );
    }

    /// A kernel that keeps states in the cache beside it, and one of another process,
    /// which keeps none. A policy follows the accounts in each.
    fn keeping() -> (Arc<Kernel>, crate::StateCache, Kernel) {
        let registry = Arc::new(crate::toys::serving(crate::toys::Bookkeeping));
        let cache = crate::StateCache::new(64 * 1024);
        let settings = || {
            let settings = Settings::new(Arc::clone(&registry));
            settings.snapshot_policy(crate::toys::each_write())
        };
        let kernel = Kernel::new(settings().state_cache(cache.clone()));
        (Arc::new(kernel), cache, Kernel::new(settings()))
    }

    /// Whether `cache` has the state of the account 1.
    fn holds(cache: &crate::StateCache) -> bool {
        cache.get(&cover("account", 1)).is_some()
    }

    /// The account 1 deleted by `kernel`.
    fn gone<S: crate::Store + angzarr_ports::Delete>(kernel: &Kernel, store: &S) {
        let deleted = kernel.delete_stream(store, &asks(40)).ready();
        let outcome = deleted.expect("deleted").outcome;
        assert!(matches!(outcome, Some(Outcome::Deleted(_))), "{outcome:?}");
    }

    /// One more cent for the account 1, by `kernel`: its key where it is refused.
    fn deposit<S: Fed>(kernel: &Kernel, store: &S) -> Result<(), String> {
        let cmd = crate::toys::AccountCmd::Deposit(1).into_any();
        let book = crate::toys::command(cover("account", 1), cmd).id(7);
        let answer = kernel.handle_any(store, book, at(50)).ready();
        answer
            .map(drop)
            .map_err(|refused| refused.code().to_string())
    }

    /// Why (STORE-DELETE-001): the state is made of what the stream held, a person's
    /// data too. A command that has read it as the delete runs would put it into memory
    /// after the delete emptied it, for as long as the program lives: nobody asks for
    /// the state of a deleted stream again.
    #[test]
    fn a_command_beside_a_delete_leaves_no_state_in_memory() {
        let (kernel, cache, elsewhere) = keeping();
        let store = FaultyStore::new(MemoryStore::new());
        crate::toys::opened_by(&crate::testing::Attended::new(elsewhere), &store, 1, 5);
        assert!(!holds(&cache), "a program that has not met the stream");
        let deletes = Arc::clone(&kernel);
        store.before(At::SnapshotRead, move |store| gone(&deletes, store));
        let refused = deposit(&kernel, &store).expect_err("the root is spent");
        assert_eq!(refused, "ANGZARR_REASON_STREAM_DELETED");
        assert!(!holds(&cache));
    }

    /// Why: the same at the other end of a command. Its event had landed, and went with
    /// the others.
    #[test]
    fn a_command_that_landed_before_a_delete_leaves_no_state_in_memory() {
        let (kernel, cache, elsewhere) = keeping();
        let store = FaultyStore::new(MemoryStore::new());
        crate::toys::opened_by(&crate::testing::Attended::new(elsewhere), &store, 1, 5);
        let deletes = Arc::clone(&kernel);
        store.before(At::Landed, move |store| gone(&deletes, store));
        assert_eq!(deposit(&kernel, &store), Ok(()), "it was taken");
        let left = pages(store.inner(), &cover("account", 1));
        assert!(matches!(&left[..], [mark] if tombstone::is(mark)));
        assert!(!holds(&cache));
    }

    /// Why: another program over the same store tells nobody here of its delete. The
    /// first that this one hears of it is the mark: a command or a read here reads it, or
    /// a handler here is handed it.
    #[tokio::test(start_paused = true)]
    async fn the_mark_of_another_programs_delete_takes_the_state_out_of_memory() {
        for by in ["a command", "a read", "a handler"] {
            let (kernel, cache, elsewhere) = keeping();
            let store = MemoryStore::new();
            let here = crate::testing::Attended::new(Kernel::clone(&kernel));
            crate::toys::opened_by(&here, &store, 1, 5);
            assert!(holds(&cache));
            gone(&elsewhere, &store);
            assert!(holds(&cache), "nobody told it");
            let account = [cover("account", 1)];
            match by {
                "a command" => drop(deposit(&kernel, &store).expect_err("the root is spent")),
                "a read" => assert_eq!(read(&kernel, &store), 0),
                _ => here.told_of(&store, &account).await.expect("told"),
            }
            assert!(!holds(&cache), "{by}");
        }
    }

    /// The cents that the account 1 has as `kernel` reads it.
    fn read<S: crate::Store>(kernel: &Kernel, store: &S) -> i64 {
        let account = cover("account", 1);
        let read = kernel.load::<crate::toys::Account, _>(store, &account);
        read.ready().expect("read").0.state().cents
    }

    /// Why: the same of a read that has the state in hand as another program deletes the
    /// stream: it meets the mark, what it had put into memory goes again, and its reader is
    /// told nothing of it.
    #[test]
    fn a_read_beside_another_programs_delete_leaves_no_state_in_memory() {
        let (kernel, cache, elsewhere) = keeping();
        let store = FaultyStore::new(MemoryStore::new());
        let opens = crate::testing::Attended::new(Kernel::clone(&elsewhere));
        crate::toys::opened_by(&opens, &store, 1, 5);
        // It has the snapshot, and reads what follows it.
        store.before(At::Read, move |store| gone(&elsewhere, store));
        assert_eq!((read(&kernel, &store), holds(&cache)), (0, false));
    }

    /// Why: a person's data is in the events before the last. Damage to that one, of which
    /// a delete needs no more than its place, must not keep them; the sequence that the
    /// caller expects counts as ever.
    #[test]
    fn a_stream_whose_last_event_is_damaged_is_deleted() {
        let store = FaultyStore::new(MemoryStore::new());
        opened(&store, &Arc::new(registry()), 1, 5);
        let kernel = Kernel::new(Settings::new(Arc::new(registry())));
        let account = cover("account", 1);
        let damaged = || crate::StoreError::Unreadable {
            stream: Box::new(account.clone()),
            sequence: 1,
            reason: angzarr_ports::Cause::new(angzarr_ports::faulty::INJECTED, []),
        };
        let expects = |sequence| DeleteStreamRequest {
            expected_sequence: Some(Sequence::at(sequence)),
            ..asks(40)
        };
        for (expected, deleted) in [(1, false), (2, true)] {
            store.fail_read_with(1, damaged());
            let answer = kernel.delete_stream(&store, &expects(expected)).ready();
            let outcome = answer.expect("answered").outcome;
            let is_deleted = matches!(outcome, Some(Outcome::Deleted(_)));
            assert_eq!(is_deleted, deleted, "{outcome:?}");
        }
        let left = pages(store.inner(), &account);
        assert!(matches!(&left[..], [mark] if tombstone::is(mark)));
    }

    /// Why (MANAGE-TRACE-001): a delete goes to the store and to a broker's readers as
    /// any event does. Without its trace the store's own steps, and what the delete
    /// sets off at every handler elsewhere, would be found nowhere.
    #[test]
    fn a_delete_is_stored_and_published_in_the_trace_of_who_asked() {
        use angzarr_ports::trace::{taken, OpenTelemetry, TraceContext};
        use std::sync::{Arc, Mutex};
        type Places = Arc<Mutex<Vec<Option<Arc<TraceContext>>>>>;
        struct Told(Places);
        impl angzarr_bus::Publish for Told {
            type Error = crate::toys::BrokerDown;

            fn publish<'a>(
                &'a self,
                _: &'a crate::v1::Cover,
                _: &'a [crate::v1::EventPage],
            ) -> impl std::future::Future<Output = Result<(), Self::Error>> + angzarr_ports::MaybeSend + 'a
            {
                std::future::poll_fn(|_| {
                    self.0.lock().unwrap().push(taken());
                    std::task::Poll::Ready(Ok(()))
                })
            }
        }
        let traced = crate::traced::Traced::new();
        let _installed = tracing::dispatcher::set_default(&traced.dispatch());
        let places = Places::default();
        let (store, kernel) = kept(|settings| {
            let settings = settings.traces(Arc::new(OpenTelemetry));
            settings.publish_to(Arc::new(Told(places.clone())))
        });
        places.lock().unwrap().clear();
        let store = angzarr_ports::faulty::FaultyStore::new(store);
        let stored = places.clone();
        store.before(angzarr_ports::faulty::At::Delete, move |_| {
            stored.lock().unwrap().push(taken());
        });
        let asks_so = asks(7);
        let deleted = tracing::info_span!("caller")
            .in_scope(|| kernel.delete_stream(&store, &asks_so).ready());
        deleted.expect("deleted");
        let caller = traced.named("caller").remove(0).trace.to_string();
        let places = places.lock().unwrap().clone();
        assert_eq!(places.len(), 2, "the store, and the broker");
        for place in places {
            let place = place.expect("a place").traceparent.clone();
            assert_eq!(place[3..35], caller);
        }
    }

    /// A broker that keeps what it is given.
    #[derive(Default)]
    struct Published(std::sync::Mutex<Vec<(crate::v1::Cover, Vec<crate::v1::EventPage>)>>);

    impl angzarr_bus::Publish for Published {
        type Error = crate::toys::BrokerDown;

        fn publish<'a>(
            &'a self,
            stream: &'a crate::v1::Cover,
            pages: &'a [crate::v1::EventPage],
        ) -> impl std::future::Future<Output = Result<(), Self::Error>> + angzarr_ports::MaybeSend + 'a
        {
            let published = (stream.clone(), pages.to_vec());
            self.0.lock().unwrap().push(published);
            std::future::ready(Ok(()))
        }
    }
}
