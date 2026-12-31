//! catch_up.feature: a catch-up projector joins without gap or duplicate.
//! A projector caught up is handed its sources from the store past its
//! positions, and again what commits after, so the events it is handed live
//! are read as its catch-up's are. A live event delivered again is a
//! running handler told of its stream again.
//!
//! An event that arrives (decision 14.166) is one the kernel commits, the
//! scenario's handlers running: each reads the stream from its position on.
//! The operator's catch-up is the kernel's in-process call (`Kernel::catch_up`), as a host makes it.

use angzarr_embedded::SignedDuration;
use std::future::Future as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_embedded::angzarr_ports::Backoff;
use angzarr_embedded::angzarr_ports::{
    CommitNotify, CommitWait, Delete, EventStore, Follower, Head, ListStreams, PositionKey,
    PositionStore, Processed, ReadStore, Slice, SnapshotStore, Standing, StoredInstant, Timestamp,
    Uuid, WireTime, Write, WriteLockHook, Written,
};
use angzarr_embedded::testing::MemoryStore;
use angzarr_embedded::v1::Sequence;
use angzarr_embedded::v1::{Cover, EventBook, EventMeta, EventPage, Snapshot};
use angzarr_embedded::{
    CatchUpError, DeadLetterStore, EventHandlers, Letter, LetterId, OnTasks, StoreError, StreamRef,
};
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope as CatchUp;
use angzarr_proto_transport_distributed::v1::{CatchUpBehind, CatchUpOutcome, StreamCatchUp};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policies::of_its_rows_kind;
use crate::tests::processed::Midway;
use crate::tests::world::{sref, Coordinator};

/// Every book the projector `name` was handed, in order.
fn books(w: &Coordinator, name: &str) -> Vec<EventBook> {
    let projected = w.projectors.get(name).expect("the projector");
    projected.books.lock().unwrap().clone()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^the projector "(\w+)" of aggregate "order" has processed nothing$"#,
        |w, c| {
            processed_nothing(w, c.arg(0));
            done()
        },
    ),
    then(r#"^"(\w+)" is not handed it$"#, |w, c| {
        not_handed_it(w, c.arg(0));
        done()
    }),
    // On demand (decision 14.166).
    when(
        r#"^the event at sequence (\d+) of (order|payment) "([\w-]+)" arrives for (?:the handler|(?:the (?:policy|reactor) )?"(\w+)")$"#,
        |w, c| {
            let (sequence, aggregate, root) = (c.arg(0), c.arg(1), c.arg(2));
            Box::pin(async move { arrives(w, sequence, aggregate, root).await })
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 and 1$"#,
        |w, c| {
            let cover = stream(w, "order", &c.arg::<String>(0));
            w.write(&cover, &["Happened", "Happened"]);
            done()
        },
    ),
    then(
        r#"^(?:the (?:projector|policy|reactor) )?"(\w+)" is handed the events at sequences (\d+) to (\d+) of (order|payment) "([\w-]+)", in sequence order$"#,
        |w, c| {
            let cover = stream(w, c.text(3), c.text(4));
            handed_in_order(w, c.arg(0), (c.arg(1), c.arg(2)), cover);
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)"'s events at sequences 0 to 2 were recorded before "([^"]+)", that at 3 at that very instant, and that at 4 after it$"#,
        |w, c| {
            let instant: Timestamp = c.text(1).parse().expect("an RFC 3339 instant");
            let second = SignedDuration::from_secs(1);
            let before = instant - second;
            let when = [before, before, before, instant, instant + second];
            recorded_at(w, c.text(0), when);
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order" has processed nothing, and its start time is "([^"]+)"$"#,
        |w, c| {
            let instant = c.text(1).parse().expect("an RFC 3339 instant");
            begins_at(w, c.text(0), instant);
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)" of aggregate "order" has processed order "([\w-]+)" to next_sequence (\d+)$"#,
        |w, c| {
            let (name, order) = (c.text(0), w.cover("order", c.text(1)));
            w.policy(name, "order", "inventory");
            of_its_rows_kind(w);
            let marked = w.hosted().outside(|store| {
                angzarr_embedded::testing::mark(store, name, sref(&order), c.arg(2))
            });
            marked.expect("the position is written");
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor) "(\w+)"'s start time is later than the event at sequence 4 of it was recorded$"#,
        |w, c| {
            let pages = w.pages(&stream(w, "order", IT));
            let meta = pages[4].meta.as_ref().expect("its meta");
            let recorded = meta.recorded_at.as_ref().map(StoredInstant::nearest);
            let recorded = recorded.unwrap_or(Timestamp::UNIX_EPOCH);
            begins_at(w, c.text(0), recorded + SignedDuration::from_secs(1));
            done()
        },
    ),
    when(
        r#"^the operator asks for the handler to be caught up on order "([\w-]+)"$"#,
        |w, c| {
            let (name, _) = w.hosted().start_time.clone().expect("a handler with one");
            let scope = CatchUp::Stream(stream(w, "order", c.text(0)));
            let running = w.started();
            let ended = running.block_on("the catch-up", async {
                let asked = running.app.catch_up(&name, scope).await;
                asked.expect("answered").next().await
            });
            let ended = ended.expect("the stream").expect("caught up");
            assert_eq!(ended.outcome(), CatchUpOutcome::CaughtUp);
            done()
        },
    ),
    then(r#"^"(\w+)" is handed nothing$"#, |w, c| {
        handed_nothing_at_all(w, c.arg(0));
        done()
    }),
    given(
        r#"^(?:the projector )?"(\w+)"(?: of aggregate "order")? has processed order "([\w-]+)" to next_sequence (\d+) and nothing of order "([\w-]+)"$"#,
        |w, c| {
            processed_two(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^the operator asks for (?:the projector )?"(\w+)" to be caught up on order "([\w-]+)"$"#,
        |w, c| Box::pin(async move { asks_stream(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^the operator asks for (?:"(\w+)"|the aggregate "([\w-]+)") to be caught up on every stream it is behind on$"#,
        |w, c| {
            let name = format!("{}{}", c.text(0), c.text(1));
            Box::pin(async move { asks_behind_all(w, name).await })
        },
    ),
    when(
        r#"^the operator asks for "(\w+)"(?:, which does not run here,)? to be caught up(?: on the aggregate "([\w-]+)")?$"#,
        |w, c| {
            Box::pin(async move {
                let aggregate = (!c.text(1).is_empty()).then(|| c.arg(1));
                let behind = CatchUp::Behind(CatchUpBehind { aggregate });
                asks_catch_up(w, c.text(0), behind).await;
            })
        },
    ),
    when(
        r#"^the operator asks for "(\w+)" to be caught up on an order stream whose root is not 16 bytes$"#,
        |w, c| Box::pin(async move { asks_short_root(w, c.arg(0)).await }),
    ),
    given(
        r#"^the operator asked for "(\w+)", which has processed nothing, to be caught up on every stream it is behind on, and it is handling the first event it was handed$"#,
        |w, c| {
            processed_nothing(w, c.arg(0));
            let projected = w.projectors.get(c.text(0)).expect("the projector");
            *projected.pauses.lock().unwrap() = Some(Arc::default());
            w.caught.asked = Some(c.arg(0));
            done()
        },
    ),
    when(r"^the operator ends the call$", |w, _| {
        ends_the_call(w);
        done()
    }),
    then(
        r#"^"(\w+)" finishes that event, which counts as handled, and is handed nothing more$"#,
        |w, c| {
            let handed = books(w, c.text(0));
            let [one] = &handed[..] else {
                panic!("the event in hand alone: {handed:?}");
            };
            let stream = one.cover.clone().expect("its stream");
            assert_eq!(w.position(c.text(0), &stream), 1);
            done()
        },
    ),
    when(r"^the operator asks for the same again$", |w, _| {
        Box::pin(async move {
            let name = w.caught.asked.clone().expect("asked before");
            asks_behind_all(w, name).await;
        })
    }),
    then(
        r#"^"(\w+)" is handed every other event of the two orders, each once, each order's in sequence order$"#,
        |w, c| {
            for (order, last) in [(IT, 4), ("0192a6b0-0000-7000-8000-0000000000b4", 1)] {
                let cover = stream(w, "order", order);
                handed_in_order(w, c.arg(0), (0, last), cover);
            }
            done()
        },
    ),
    then(r#"^it is handed nothing of order "([\w-]+)"$"#, |w, c| {
        let names: Vec<String> = w.projectors.keys().cloned().collect();
        for name in names {
            handed_nothing_of(w, name, c.arg(0));
        }
        done()
    }),
    then(
        r#"^the answer reports order "([\w-]+)" caught up from position (\d+) to (\d+), (\d+) of (\d+)$"#,
        |w, c| {
            reports_from_to(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the events at sequences (\d+) and (\d+) of order "([\w-]+)" and (\d+) and (\d+) of order "([\w-]+)", each stream in sequence order$"#,
        |w, c| {
            let first = (c.arg(1), c.arg(2), c.arg(3));
            let second = (c.arg(4), c.arg(5), c.arg(6));
            handed_two_streams(w, c.arg(0), first, second);
            done()
        },
    ),
    then(
        r"^the answer reports each of the two streams caught up, numbered 1 of 2 and 2 of 2 in the order they ended$",
        |w, _| {
            each_caught_numbered(w);
            done()
        },
    ),
    then(
        r#"^the position of "(\w+)" on each of the two is past its last event$"#,
        |w, c| {
            let caught = the_caught(w).to_vec();
            assert_eq!(caught.len(), 2, "{caught:?}");
            for one in caught {
                let stream = one.cover.expect("its stream");
                let events = w.pages(&stream).len() as u64;
                assert_eq!(w.position(c.text(0), &stream), events, "{stream:?}");
            }
            done()
        },
    ),
    given(
        r#"^(?:the projector )?"(\w+)"(?: has processed nothing, and)? fails on the event at sequence (\d+) of order "([\w-]+)"$"#,
        |w, c| {
            fails_at(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(
        r#"^the event at sequence (\d+) of order "([\w-]+)" is dead-lettered$"#,
        |w, c| {
            sequence_lettered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the answer reports order "([\w-]+)" failed at position (\d+)(?:, and order "([\w-]+)" caught up from no position to (\d+))?$"#,
        |w, c| {
            reports_failed(w, c.text(0), c.arg(1));
            if !c.text(2).is_empty() {
                let other = caught_of(w, c.text(2));
                assert_eq!(other.outcome(), CatchUpOutcome::CaughtUp, "{other:?}");
                let moved = (other.from_position, other.position);
                assert_eq!(moved, (None, Some(Sequence::at(c.arg(3)))), "{other:?}");
            }
            done()
        },
    ),
    then(r"^one dead letter holds the event that failed$", |w, _| {
        let letters = w.letters();
        let failed: Vec<_> = (the_caught(w).iter())
            .filter(|one| one.outcome() == CatchUpOutcome::Failed)
            .map(|one| (one.cover.clone(), one.position))
            .collect();
        let held: Vec<_> = (letters.iter())
            .map(|letter| (Some(letter.stream.clone()), letter.event.sequence))
            .collect();
        assert_eq!(held.len(), 1, "{letters:?}");
        assert_eq!(held, failed);
        done()
    }),
    then(r"^the call fails (\w+) with reason (\w+)$", |w, c| {
        refused(w, c.arg(0), c.arg(1));
        done()
    }),
    given(
        r#"^payment "([\w-]+)" holds events at sequences 0 and 1$"#,
        |w, c| {
            let cover = stream(w, "payment", c.text(0));
            w.write(&cover, &["Happened", "Happened"]);
            done()
        },
    ),
    given(
        r#"^the (?:policy|reactor|(projector)) "(\w+)" of aggregate "order", fed over <event bus>, has processed order "([\w-]+)" to next_sequence (\d+)$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            if c.text(0).is_empty() {
                w.policy(c.text(1), "order", "inventory");
                of_its_rows_kind(w);
            }
            mark(w, c.text(1), c.text(2), c.arg(3));
            done()
        },
    ),
    when(
        r#"^the event at sequence (\d+) of it arrives for the (?:policy|reactor|projector) "(\w+)" while (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let second = match w.resolve(c.text(2)).as_str() {
                    "the bus delivers the same event a second time" => Second::Delivery,
                    asks if asks.starts_with("the operator asks for") => Second::CatchUp,
                    other => panic!("no such cause: {other}"),
                };
                arrives_with(w, c.arg(1), c.arg(0), second).await;
            })
        },
    ),
    then(
        r#"^the (?:policy|reactor|projector) "(\w+)" is handed the events at sequences (\d+) to (\d+) of it, each exactly once, in sequence order$"#,
        |w, c| {
            handed_in_order(w, c.arg(0), (c.arg(1), c.arg(2)), stream(w, "order", IT));
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed every event of both, one at a time, each stream's in sequence order$"#,
        |w, c| {
            every_event_of_both(w, c.arg(0));
            done()
        },
    ),
];

fn processed_nothing(w: &mut Coordinator, name: String) {
    assert!(books(w, &name).is_empty());
}

fn not_handed_it(w: &mut Coordinator, name: String) {
    if let Some(def) = w.policies.iter().find(|def| def.name == name) {
        let script = def.script.lock().unwrap();
        assert!(script.sources.is_empty(), "{name} is handed nothing");
        return;
    }
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}

// ------------------------------------------- on demand (decision 14.166)

/// What catch_up.feature's arrivals, start and operator calls came to.
#[derive(Default)]
pub(crate) struct Caught {
    /// Whether the scenario's recording projectors are registered, in the
    /// registry: set once an event arrives or the operator calls.
    pub(crate) inline: bool,
    /// The last catch-up's answer.
    caught: Option<Result<Vec<StreamCatchUp>, CatchUpError>>,
    /// The handler asked for in a call that is ended.
    asked: Option<String>,
}

/// The scenario's store: each call first yields once to the runtime, so
/// calls made at once interleave at every store call, as they do over a store
/// that waits on its disk.
#[derive(Clone)]
pub(crate) struct Yielding {
    store: MemoryStore,
    /// Its records of the handlers' dead letters cannot be reached.
    pub(crate) away: bool,
    /// The streams it took a write to, or a delete of, in order.
    pub(crate) written: Arc<Mutex<Vec<Cover>>>,
    /// Told when a delete is asked for, which is then never made: the process
    /// ends there.
    pub(crate) ends: Option<Arc<tokio::sync::Notify>>,
    /// It ends so at a write as well, once this many streams were written.
    pub(crate) ends_after: Option<usize>,
    /// Every event read for a handler, up to a sequence, in order: a command has its
    /// stream read to the end.
    pub(crate) read: Arc<Mutex<Vec<(Cover, u64)>>>,
    /// How often its streams were listed.
    pub(crate) listed: Arc<AtomicUsize>,
    /// How often it was asked what waits for each handler, and whether it answers.
    pub(crate) counted: Arc<AtomicUsize>,
    pub(crate) silent: Arc<AtomicBool>,
    /// The first question which streams wait for a handler has no answer until this says.
    pub(crate) looked: Option<Arc<tokio::sync::Notify>>,
}

impl Yielding {
    /// The store that keeps the dead letters can be reached.
    fn is_reached(&self) -> Result<(), StoreError> {
        let cause = angzarr_embedded::angzarr_ports::Cause::new("store-away", []);
        match self.away {
            true => Err(StoreError::transient(cause)),
            false => Ok(()),
        }
    }

    /// `result`, `stream` kept as written where it is a success.
    fn keep<T>(
        &self,
        stream: Option<Cover>,
        result: Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if result.is_ok() {
            self.written.lock().unwrap().extend(stream);
        }
        result
    }

    /// The process ends here, if it is to.
    async fn ended(&self) {
        if let Some(ends) = &self.ends {
            ends.notify_one();
            std::future::pending::<()>().await;
        }
    }

    pub(crate) fn over(store: &MemoryStore) -> Yielding {
        Yielding {
            store: store.clone(),
            away: false,
            written: Arc::default(),
            ends: None,
            ends_after: None,
            read: Arc::default(),
            listed: Arc::default(),
            counted: Arc::default(),
            silent: Arc::default(),
            looked: None,
        }
    }
}

impl DeadLetterStore for Yielding {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        tokio::task::yield_now().await;
        self.is_reached()?;
        self.store.letters(handler, stream, after, limit).await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let given = (self.store).letters_given_again(handler, stream, after, limit);
        given.await
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.is_reached()?;
        self.store.give_again(id, at).await
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.is_reached()?;
        self.store.discard(id, forgets).await
    }
}

impl Delete for Yielding {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_embedded::angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        tokio::task::yield_now().await;
        self.ended().await;
        let deleted = self.store.delete(stream, expected, meta, hearers).await;
        self.keep(Some(stream.to_cover()), deleted)
    }
}

impl angzarr_embedded::angzarr_ports::buffer::Buffer for Yielding {
    async fn take_in(
        &self,
        taking: angzarr_embedded::angzarr_ports::buffer::TakeIn<'_>,
        ids: angzarr_embedded::angzarr_ports::buffer::Ids,
    ) -> Result<angzarr_embedded::angzarr_ports::buffer::TakenIn, StoreError> {
        self.store.take_in(taking, ids).await
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        self.store.feed_place(line).await
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_embedded::angzarr_ports::buffer::LineFacts, StoreError> {
        self.store.buffered_facts(line, from, to).await
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.store.open_lines(ingester, after, limit).await
    }

    async fn buffer_backlog(
        &self,
        ingesters: &[&str],
    ) -> Result<Vec<angzarr_embedded::angzarr_ports::Backlog>, StoreError> {
        self.store.buffer_backlog(ingesters).await
    }
}

impl EventStore for Yielding {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        tokio::task::yield_now().await;
        let written = self.written.lock().unwrap().len();
        if self.ends_after == Some(written) {
            self.ended().await;
        }
        let stream = write.events.as_ref().map(|events| events.stream.to_cover());
        self.keep(stream, self.store.write(write).await)
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        tokio::task::yield_now().await;
        let slice = self.store.read(stream, from, to).await?;
        let read = (slice.pages.iter()).map(|page| (stream.to_cover(), page.plain_sequence()));
        self.read
            .lock()
            .unwrap()
            .extend(read.filter(|_| to.is_some()));
        Ok(slice)
    }

    async fn head(&self, stream: StreamRef<'_>) -> Result<Head, StoreError> {
        tokio::task::yield_now().await;
        self.store.head(stream).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        tokio::task::yield_now().await;
        self.store.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.store.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        tokio::task::yield_now().await;
        self.listed.fetch_add(1, Ordering::SeqCst);
        self.store.covers(aggregate).await
    }

    async fn write_hooked(
        &self,
        write: Write<'_>,
        hook: &dyn WriteLockHook,
    ) -> Result<Written, StoreError> {
        tokio::task::yield_now().await;
        let stream = write.events.as_ref().map(|events| events.stream.to_cover());
        self.keep(stream, self.store.write_hooked(write, hook).await)
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        if let Some(looked) = &self.looked {
            looked.notified().await;
            looked.notify_one();
        }
        self.store.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.store.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(
        &self,
        hearers: &[&str],
    ) -> Result<Vec<angzarr_embedded::angzarr_ports::Backlog>, StoreError> {
        self.counted.fetch_add(1, Ordering::SeqCst);
        if self.silent.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.store.backlog(hearers).await
    }
}

impl angzarr_embedded::Store for Yielding {
    fn runtime_store(&self) -> &impl angzarr_embedded::angzarr_ports::RuntimeStore {
        self.store.runtime_store()
    }
}

impl SnapshotStore for Yielding {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        tokio::task::yield_now().await;
        self.store.read_snapshot(stream).await
    }
}

impl PositionStore for Yielding {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        tokio::task::yield_now().await;
        self.store.position(key).await
    }

    async fn start(
        &self,
        start: angzarr_embedded::angzarr_ports::Start<'_>,
    ) -> Result<angzarr_embedded::angzarr_ports::Begun, StoreError> {
        self.store.start(start).await
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.store.note_compensation(key, position).await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.store.standing(key).await
    }
}

impl ListStreams for Yielding {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        tokio::task::yield_now().await;
        self.listed.fetch_add(1, Ordering::SeqCst);
        self.store.list_streams(aggregate).await
    }
}

impl Processed for Yielding {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        tokio::task::yield_now().await;
        self.listed.fetch_add(1, Ordering::SeqCst);
        self.store.processed(handler).await
    }
}

impl CommitNotify for Yielding {
    fn next_commit(&self) -> CommitWait {
        self.store.next_commit()
    }

    fn follow(&self) -> Follower {
        self.store.follow()
    }
}

impl ReadStore for Yielding {
    type Reads<'s>
        = <MemoryStore as ReadStore>::Reads<'s>
    where
        Self: 's;

    async fn begin_read(&self) -> Result<Self::Reads<'_>, StoreError> {
        self.store.begin_read().await
    }
}

/// `w`'s cover of `aggregate` `root`.
fn stream(w: &Coordinator, aggregate: &str, root: &str) -> Cover {
    w.cover(aggregate, root)
}

/// The sequences `name` was handed of `cover`, in the order handed.
fn sequences(w: &Coordinator, name: &str, cover: &Cover) -> Vec<u64> {
    (crate::tests::processed::handed(w, name, cover).iter())
        .flat_map(|book| book.pages.iter().map(EventPage::plain_sequence))
        .collect()
}

/// The event at `sequence` of `aggregate` `root` committed through the
/// kernel, the scenario's projectors registered with it: it arrives for every
/// handler of the aggregate.
async fn arrives(w: &mut Coordinator, sequence: u64, aggregate: String, root: String) {
    w.caught.inline = true;
    let cover = stream(w, &aggregate, &root);
    assert_eq!(w.pages(&cover).len() as u64, sequence, "the stream's next");
    w.begin();
    w.record(&cover, "Happened", None).await;
    let (_, answer) = w.handled.last().expect("the event's command");
    assert!(answer.is_ok(), "the event is recorded: {answer:?}");
}

/// The `order`'s events, each recorded `when` it says in place of when the
/// Background had them recorded.
fn recorded_at(w: &mut Coordinator, order: &str, when: [Timestamp; 5]) {
    let order = stream(w, "order", order);
    w.hosted().changes("DELETE FROM events");
    for recorded_at in when {
        let meta = EventMeta {
            recorded_at: Some(WireTime::of(recorded_at)),
            ..EventMeta::default()
        };
        w.write_recorded(&order, "Happened", meta);
    }
}

/// The row's handler `name` given `start` as its start time.
fn begins_at(w: &mut Coordinator, name: &str, start: Timestamp) {
    w.policy(name, "order", "inventory");
    of_its_rows_kind(w);
    w.hosted().start_time = Some((name.to_string(), start));
}

/// A future the in-memory store answers at once.
fn futures_ready<T>(future: impl std::future::Future<Output = Result<T, StoreError>>) -> T {
    angzarr_embedded::testing::block_on_ready(future).expect("the in-memory store")
}

pub(crate) fn mark(w: &Coordinator, name: &str, order: &str, at: u64) {
    let cover = stream(w, "order", order);
    let stream = StreamRef::try_from(&cover).expect("a stream");
    futures_ready(angzarr_embedded::testing::mark(&w.store, name, stream, at));
}

fn processed_two(w: &mut Coordinator, name: String, first: String, at: u64, nothing: String) {
    mark(w, &name, &first, at);
    assert_eq!(w.position(&name, &stream(w, "order", &nothing)), 0);
}

fn fails_at(w: &mut Coordinator, name: String, sequence: u64, order: String) {
    assert!(sequence < w.pages(&stream(w, "order", &order)).len() as u64);
    let projected = w.projectors.get_mut(&name).expect("the projector");
    projected.fails_at = Some(sequence);
}

/// The catch-up, as the operator asks it.
pub(crate) async fn asks_catch_up(w: &mut Coordinator, name: &str, scope: CatchUp) {
    w.caught.inline = true;
    w.begin();
    let registry = Arc::new(w.registry());
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let caught = kernel.catch_up(&store, name, scope);
    let caught = w.heard(caught).await;
    w.caught.caught = Some(caught);
}

/// The call asked for, its caller gone while the handler is at the first event
/// it is handed, which it then finishes.
fn ends_the_call(w: &mut Coordinator) {
    w.caught.inline = true;
    w.begin();
    let name = w.caught.asked.clone().expect("asked");
    let projected = w.projectors.get(&name).expect("the projector");
    let midway = projected.pauses.lock().unwrap().clone().expect("it waits");
    let registry = Arc::new(w.registry());
    let kernel = w.kernel(&registry);
    let runtime = tokio::runtime::Builder::new_current_thread().build();
    let left = left_in_the_middle(kernel.kernel(), &w.store, (&name, &midway));
    runtime.expect("a runtime").block_on(left);
}

/// `kernel`'s handlers running over `store` as an application runs them, on the
/// runtime that this is called on.
pub(crate) fn started<S>(kernel: &angzarr_embedded::Kernel, store: &Arc<S>) -> EventHandlers
where
    S: angzarr_embedded::Store
        + Delete
        + DeadLetterStore
        + angzarr_embedded::angzarr_ports::buffer::Buffer
        + CommitNotify
        + 'static,
{
    let on = OnTasks {
        spawn: &angzarr_embedded_host::TokioSpawn::current(),
        retry: Backoff {
            initial: SignedDuration::ZERO,
            multiplier: 1.0,
            max: SignedDuration::ZERO,
            jitter: 0.0,
        },
        conditions: &RuntimeConditions::starting(),
        told: Arc::new(|_| {}),
    };
    EventHandlers::start(kernel, store, &on)
}

/// `kernel`'s handlers running over `store`, a catch-up of `name` left once the
/// handler is `midway`, and the handlers waited for until they owe nothing.
async fn left_in_the_middle(
    kernel: &angzarr_embedded::Kernel,
    store: &MemoryStore,
    (name, midway): (&str, &Midway),
) {
    let handlers = started(kernel, &Arc::new(store.clone()));
    {
        let behind = CatchUp::Behind(CatchUpBehind { aggregate: None });
        let asked = kernel.catch_up(store, name, behind).await;
        let mut caught = asked.expect("answered");
        let mut next = std::pin::pin!(caught.next());
        let mut reached = std::pin::pin!(midway.reached.notified());
        std::future::poll_fn(|cx| {
            assert!(next.as_mut().poll(cx).is_pending(), "it is at its first");
            reached.as_mut().poll(cx)
        })
        .await;
    }
    midway.goes_on.notify_one();
    handlers.quiet().await;
    handlers.shutdown(std::time::Duration::ZERO).await;
}

pub(crate) async fn asks_stream(w: &mut Coordinator, name: String, order: String) {
    let cover = stream(w, "order", &order);
    asks_catch_up(w, &name, CatchUp::Stream(cover)).await;
}

/// `name` caught up on every stream it is behind on.
pub(crate) async fn catches_up_behind(w: &mut Coordinator, name: &str) {
    asks_catch_up(w, name, CatchUp::Behind(CatchUpBehind { aggregate: None })).await;
    let caught = w.caught.caught.as_ref().expect("asked");
    assert!(caught.is_ok(), "{caught:?}");
}

pub(crate) async fn asks_behind_all(w: &mut Coordinator, name: String) {
    asks_catch_up(w, &name, CatchUp::Behind(CatchUpBehind { aggregate: None })).await;
}

async fn asks_short_root(w: &mut Coordinator, name: String) {
    let cover = Cover {
        root: Some(angzarr_embedded::v1::Uuid {
            value: vec![1, 2].into(),
        }),
        ..stream(w, "order", "0192a6b0-0000-7000-8000-000000000090")
    };
    asks_catch_up(w, &name, CatchUp::Stream(cover)).await;
}

fn handed_in_order(w: &mut Coordinator, name: String, range: (u64, u64), cover: Cover) {
    let handed = sequences(w, &name, &cover);
    assert_eq!(handed, (range.0..=range.1).collect::<Vec<_>>(), "{name}");
}

fn handed_two_streams(
    w: &mut Coordinator,
    name: String,
    first: (u64, u64, String),
    second: (u64, u64, String),
) {
    for (a, b, order) in [first, second] {
        let handed = sequences(w, &name, &stream(w, "order", &order));
        assert_eq!(handed, [a, b], "{name} of {order}");
    }
}

fn handed_nothing_at_all(w: &mut Coordinator, name: String) {
    assert_eq!(books(w, &name), [], "{name} is handed nothing");
}

fn handed_nothing_of(w: &mut Coordinator, name: String, order: String) {
    assert_eq!(
        sequences(w, &name, &stream(w, "order", &order)),
        [0_u64; 0],
        "{name}"
    );
}

pub(crate) fn the_caught(w: &Coordinator) -> &[StreamCatchUp] {
    let caught = w.caught.caught.as_ref().expect("a catch-up");
    caught.as_ref().expect("the catch-up is answered")
}

pub(crate) fn caught_of<'w>(w: &'w Coordinator, order: &str) -> &'w StreamCatchUp {
    let cover = stream(w, "order", order);
    (the_caught(w).iter())
        .find(|c| c.cover.as_ref() == Some(&cover))
        .unwrap_or_else(|| panic!("{order} reported: {:?}", the_caught(w)))
}

fn reports_from_to(w: &mut Coordinator, order: String, from: u64, to: u64, done: u64, total: u64) {
    let caught = caught_of(w, &order);
    assert_eq!(caught.outcome(), CatchUpOutcome::CaughtUp, "{caught:?}");
    assert_eq!(
        (caught.from_position, caught.position),
        (Some(Sequence::at(from)), Some(Sequence::at(to))),
        "{caught:?}"
    );
    assert_eq!((caught.done, caught.total), (done, total), "{caught:?}");
    assert_eq!(the_caught(w).len() as u64, total, "{:?}", the_caught(w));
}

fn each_caught_numbered(w: &mut Coordinator) {
    let numbered: Vec<_> = (the_caught(w).iter())
        .map(|c| (c.outcome(), c.done, c.total))
        .collect();
    let caught_up = CatchUpOutcome::CaughtUp;
    assert_eq!(numbered, [(caught_up, 1, 2), (caught_up, 2, 2)]);
}

fn sequence_lettered(w: &mut Coordinator, sequence: u64, order: String) {
    let cover = stream(w, "order", &order);
    let letters = w.letters();
    let holds = (letters.iter())
        .any(|letter| letter.stream == cover && letter.event.plain_sequence() == sequence);
    assert!(holds, "{sequence} dead-lettered: {letters:?}");
}

/// `order`'s catch-up stopped at the event at `at`, which failed.
fn reports_failed(w: &Coordinator, order: &str, at: u64) {
    let caught = caught_of(w, order);
    assert_eq!(
        (caught.outcome(), caught.position),
        (CatchUpOutcome::Failed, Some(Sequence::at(at))),
        "{caught:?}"
    );
}

fn refused(w: &mut Coordinator, status: String, reason: String) {
    use angzarr_embedded::coded_diagnostic::Diagnostic as _;
    let status = crate::tests::answer::status(&status);
    let refused = w.apps.ingesting.refused().or(w.dlq.refused());
    if let Some(error) = refused {
        assert_eq!((error.code, &*error.key), (status, &*reason));
        return;
    }
    if let Some(Err(error)) = &w.apps.ended {
        assert_eq!((error.code, &*error.key), (status, &*reason));
        return;
    }
    let Some(caught) = w.caught.caught.as_ref() else {
        let answer = w.answer();
        assert_eq!(answer.status(), Some(status), "{answer:?}");
        assert_eq!(answer.reason(), Some(&*reason), "{answer:?}");
        return;
    };
    let error = caught.as_ref().expect_err("the call is refused");
    assert_eq!(error.code(), reason, "{error:?}");
    assert_eq!(error.status(), status, "{error:?}");
}

/// The order catch_up.feature's background has the store hold.
const IT: &str = "0192a6b0-0000-7000-8000-000000000090";

/// What has the runtime look at a stream beside the event that arrives.
#[derive(Clone, Copy)]
enum Second {
    Delivery,
    CatchUp,
}

/// The event at `at` of the order [`IT`] committed, and the runtime told of
/// the stream a second time at once, over a store that yields at each call
/// so the two interleave.
async fn arrives_with(w: &mut Coordinator, name: String, at: u64, second: Second) {
    w.caught.inline = true;
    let cover = stream(w, "order", IT);
    assert_eq!(w.pages(&cover).len() as u64, at, "the stream's next");
    w.begin();
    let book = w.command(&cover, "RecordHappened");
    let registry = Arc::new(w.registry());
    let (now, _) = w.next_sample();
    let store = Yielding::over(&w.store);
    let kernel = w.kernel(&registry);
    let looking = async {
        match second {
            Second::Delivery => {
                let told = kernel.told_of(&store, std::slice::from_ref(&cover)).await;
                told.expect("the stream's head is read");
            }
            Second::CatchUp => {
                let scope = CatchUp::Stream(cover.clone());
                let caught = kernel.kernel().catch_up(&store, &name, scope);
                let caught = angzarr_embedded::testing::to_end(caught);
                caught.await.expect("the catch-up is answered");
            }
        }
    };
    let arriving = kernel.kernel().handle_any(&store, book, now);
    let both = async { tokio::join!(looking, arriving) };
    let ((), arrived) = kernel.during(&store, both).await;
    assert!(arrived.is_ok(), "{arrived:?}");
}

/// Each event of the order's and the payment's streams handed to `name`
/// once, one at a time, each stream's in sequence order.
fn every_event_of_both(w: &mut Coordinator, name: String) {
    let books = books(w, &name);
    assert!(books.iter().all(|book| book.pages.len() == 1), "{books:?}");
    let payment = "0192a6b0-0000-7000-8000-000000000071";
    let order = "0192a6b0-0000-7000-8000-000000000070";
    let streams = [stream(w, "order", order), stream(w, "payment", payment)];
    for cover in &streams {
        let held: Vec<u64> = (w.pages(cover).iter())
            .map(EventPage::plain_sequence)
            .collect();
        assert!(!held.is_empty(), "{cover:?} holds events");
        assert_eq!(sequences(w, &name, cover), held, "{cover:?}");
    }
}
