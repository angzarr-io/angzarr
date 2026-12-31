//! A stream's end, through the kernel: what is recorded, what is refused after
//! it, and what stands when a message and an end meet.

use std::sync::Arc;

use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_proto_transport_distributed::v1::{end_stream_response::Outcome, EndStreamRequest};

use super::is;
use crate::angzarr_router::error::{Code, CodedError};
use crate::toys::prelude::*;
use crate::toys::{at, cover, opened, registry};
use crate::toys::{command, AccountCmd};
use crate::v1::{event_meta::Causation, EventMeta, RequestCause, Sequence, Uuid};
use crate::{
    log, Answer, CommandBookExt as _, Failure, Handled, Kernel, KernelError, Payload as _, Settings,
};

/// The account 1 with its two events, and a kernel over `settings`' of them.
fn kept(settings: impl FnOnce(Settings) -> Settings) -> (MemoryStore, Kernel) {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    opened(&store, &registry, 1, 5);
    (store, Kernel::new(settings(Settings::new(registry))))
}

/// A person's request, `id` its own, for the account 1 to end.
fn asks(id: u8) -> EndStreamRequest {
    EndStreamRequest {
        stream: Some(cover("account", 1)),
        request_id: Some(Uuid::from_bytes([id; 16])),
        ..EndStreamRequest::default()
    }
}

/// A client's deposit to the account 1, `id` its own.
fn deposit(id: u128) -> crate::v1::CommandBook {
    command(cover("account", 1), AccountCmd::Deposit(25).into_any())
        .with_id(crate::toys::command_id(id))
}

/// What a store that is asked by `kernel` answers `request`.
fn asked<S: crate::Store>(
    (store, kernel): (&S, &Kernel),
    request: &EndStreamRequest,
) -> Result<Outcome, CodedError> {
    let answer = kernel.end_stream(store, request).ready();
    answer.map(|answer| answer.outcome.expect("an outcome"))
}

/// The sequence of the end that `outcome` names.
fn end_at(outcome: &Outcome) -> u64 {
    let Outcome::Ended(ended) = outcome else {
        panic!("ended: {outcome:?}");
    };
    let end = ended.end.as_ref().expect("the event that ended it");
    assert_eq!(end.stream, Some(cover("account", 1)));
    end.sequence.expect("a sequence").sequence
}

/// How many ends the account 1 holds, and that nothing follows the one.
fn ends(store: &MemoryStore) -> usize {
    let pages = pages(store, &cover("account", 1));
    let ends = pages.iter().filter(|page| is(page)).count();
    assert_eq!(ends > 0, pages.last().is_some_and(is), "{pages:?}");
    ends
}

/// Why `answer` was refused for a stream that is over: its key.
fn over(answer: Result<Answer, Failure<std::convert::Infallible>>) -> String {
    match answer {
        Err(Failure::Kernel(KernelError::Router(coded))) => {
            assert_eq!(coded.code, Code::FailedPrecondition);
            let stream = crate::error::cover_text(&cover("account", 1));
            assert_eq!(coded.args.get("stream"), Some(&stream));
            coded.key
        }
        answer => panic!("refused: {:?}", answer.err()),
    }
}

const ENDED: &str = "ANGZARR_REASON_STREAM_ENDED";

/// Why (C-1064, C-2280): whoever asks is told which event ended the stream, so
/// that he can look; asked again he is told the same one, and there is no second.
/// The end says who asked for it, in which correlation, and no version of the
/// business logic, which decided nothing.
#[test]
fn a_stream_is_ended_once_and_the_answer_names_its_end() {
    let correlation = Uuid::from_bytes([4; 16]);
    for (given, carried) in [
        (None, Uuid::from_bytes([3; 16])),
        (Some(correlation.clone()), correlation),
    ] {
        let (store, kernel) = kept(|settings| settings);
        let before = pages(&store, &cover("account", 1));
        let request = EndStreamRequest {
            correlation_id: given,
            ..asks(3)
        };
        let ended = asked((&store, &kernel), &request).expect("ended");
        assert_eq!(end_at(&ended), 2);
        let after = pages(&store, &cover("account", 1));
        let (end, kept) = after.split_last().expect("events");
        assert_eq!(kept, before, "it keeps what it held");
        assert_eq!((is(end), end.sequence), (true, Some(Sequence::at(2))));
        let Some(EventMeta {
            causation,
            correlation_id,
            program_version,
            recorded_at: Some(_),
        }) = &end.meta
        else {
            panic!("its meta: {end:?}");
        };
        let request_id = request.request_id.clone();
        let cause = Causation::Request(RequestCause { request_id });
        assert_eq!(causation.as_ref(), Some(&cause));
        assert_eq!(correlation_id.as_ref(), Some(&carried));
        assert_eq!(program_version, "");

        for again in [request, asks(8)] {
            let ended = asked((&store, &kernel), &again).expect("ended still");
            assert_eq!(end_at(&ended), 2);
        }
        assert_eq!(pages(&store, &cover("account", 1)), after);
    }
}

/// Why (C-1064): a mistyped root is not to be closed for good, so nothing is
/// written where there was no stream, and it takes its first command.
#[test]
fn a_stream_that_never_was_is_not_ended() {
    let (store, kernel) = kept(|settings| settings);
    let never = EndStreamRequest {
        stream: Some(cover("account", 9)),
        ..asks(7)
    };
    let answered = asked((&store, &kernel), &never).expect("answered");
    assert!(matches!(answered, Outcome::NoSuchStream(_)));
    assert_eq!(pages(&store, &cover("account", 9)), []);
}

/// Why (C-1064): a store that failed may have recorded the end all the same.
/// Asked again, the stream is ended once.
#[test]
fn an_end_that_failed_is_asked_for_again_and_recorded_once() {
    for (fault, before) in [(Fault::Unavailable, 0), (Fault::LandsThenFails, 1)] {
        let (store, kernel) = kept(|settings| settings);
        let store = FaultyStore::new(store);
        store.fail([fault]);
        let failed = asked((&store, &kernel), &asks(7)).expect_err("not known");
        let unavailable = "ANGZARR_REASON_STORE_UNAVAILABLE";
        assert_eq!(
            (failed.code, &*failed.key),
            (Code::Unavailable, unavailable)
        );
        assert_eq!(ends(store.inner()), before);
        let ended = asked((&store, &kernel), &asks(7)).expect("ended");
        assert_eq!(end_at(&ended), 2);
        assert_eq!(ends(store.inner()), 1);
    }
}

/// Why (C-2281, ruling 440): a request that does not say who asks for what, one
/// for a stream that is not kept here, one for a trial, and one that is to wait
/// for a handler that nobody runs, each end nothing.
#[test]
fn a_request_that_is_wrong_ends_nothing_and_says_what_is() {
    let (store, kernel) = kept(|settings| settings);
    let short = Some(Uuid {
        value: vec![1, 2].into(),
    });
    let of = |stream| EndStreamRequest { stream, ..asks(9) };
    let id = |request_id| EndStreamRequest {
        request_id,
        ..asks(9)
    };
    let malformed = "angzarr-embedded-malformed-end";
    let edition = crate::v1::Cover {
        edition: Some("what-if".to_string()),
        ..cover("account", 1)
    };
    let correlated = EndStreamRequest {
        correlation_id: short.clone(),
        ..asks(9)
    };
    let waits = EndStreamRequest {
        handlers: vec!["OrderSummary".to_string()],
        ..asks(9)
    };
    let rootless = crate::v1::Cover {
        root: None,
        ..cover("account", 1)
    };
    let rows = [
        (id(None), malformed, "request_id"),
        (id(short), malformed, "request_id"),
        (correlated, malformed, "correlation_id"),
        (of(None), malformed, "stream"),
        (of(Some(rootless)), malformed, "stream"),
        (
            of(Some(edition)),
            "angzarr-embedded-malformed-unknown-edition",
            "",
        ),
        (
            of(Some(cover("nobodys", 1))),
            "angzarr-embedded-malformed-unknown-aggregate",
            "",
        ),
        (waits, "ANGZARR_REASON_SYNC_HANDLER_NOT_SUBSCRIBED", ""),
    ];
    for (request, key, field) in rows {
        let refused = asked((&store, &kernel), &request).expect_err(key);
        assert_eq!((refused.code, &*refused.key), (Code::InvalidArgument, key));
        let named = refused.args.get("field").map_or("", |field| field);
        assert_eq!(named, field, "{request:?}");
        assert_eq!(ends(&store), 0);
    }
}

/// Why (C-1903): who finds that a stream takes nothing any more learns from the
/// log that its end was asked for, and what every other request came to.
#[test]
fn each_request_is_told_in_the_log_once() {
    let (store, kernel) = kept(|settings| settings);
    let logged = crate::testing::Logged::new();
    let unnamed = EndStreamRequest {
        request_id: None,
        ..asks(7)
    };
    let never = EndStreamRequest {
        stream: Some(cover("account", 9)),
        ..asks(7)
    };
    for request in [unnamed, asks(7), never] {
        let call = kernel.end_stream(&store, &request);
        let _answered = logged.during(call).ready();
    }
    let acts = logged.of(log::ACTS);
    let said = |field| -> Vec<_> { acts.iter().map(|act| act.field(field)).collect() };
    assert_eq!(said(log::ACT), [Some(log::END_STREAM); 3]);
    let malformed = "angzarr-embedded-malformed-end";
    let outcomes = [malformed, "ended: 1", "no_such_stream: 1"].map(Some);
    assert_eq!(said(log::OUTCOME), outcomes);
}

/// Why (AGG-OVER-001, C-0728): what is over takes nothing new, whatever it
/// expects of the stream; but a message that was taken before the end is the
/// same message again, and its sender must learn that it was.
#[test]
fn an_ended_stream_refuses_what_is_new_and_answers_what_it_had_taken() {
    let (store, kernel) = kept(|settings| settings);
    let taken = kernel.handle_any(&store, deposit(30), at(30)).ready();
    assert!(matches!(taken, Ok(Answer::Accepted(Handled::Applied(_)))));
    asked((&store, &kernel), &asks(7)).expect("ended");
    let before = pages(&store, &cover("account", 1));

    let again = kernel.handle_any(&store, deposit(30), at(31)).ready();
    let Ok(Answer::Accepted(Handled::Duplicate(events))) = again else {
        panic!("a repeat: {:?}", again.err());
    };
    let recorded: Vec<_> = events
        .pages
        .iter()
        .map(|one| one.plain_sequence())
        .collect();
    assert_eq!(recorded, [2]);

    for new in [deposit(31), deposit(32).at(0), deposit(33).at(4)] {
        assert_eq!(over(kernel.handle_any(&store, new, at(32)).ready()), ENDED);
    }
    let payment = crate::toys::AccountFact::PaymentReceived(50).into_any();
    let fact = crate::toys::fact(cover("account", 1), payment, "pi_1");
    let recorded = kernel.record_any(&store, fact, at(33)).ready();
    assert_eq!(over(recorded.map(Answer::Accepted)), ENDED);
    assert_eq!(pages(&store, &cover("account", 1)), before);
}

/// Why (AGG-OVER-001): a command that was being decided when the stream ended
/// was decided on a stream that went on. Whichever is recorded first stands, and
/// the other learns of it: the command is refused.
#[test]
fn a_command_that_the_end_overtakes_is_refused() {
    let (store, kernel) = kept(|settings| settings);
    let store = FaultyStore::new(store);
    let person = kernel.clone();
    store.before(At::Write, move |store: &MemoryStore| {
        asked((store, &person), &asks(7)).expect("ended meanwhile");
    });
    let refused = kernel.handle_any(&store, deposit(30), at(30)).ready();
    assert_eq!(over(refused), ENDED);
    assert_eq!(pages(store.inner(), &cover("account", 1)).len(), 3);
    assert_eq!(ends(store.inner()), 1);
}

/// Why (AGG-OVER-001): the same race won by the command. Its event is not to be
/// lost, and the stream is ended all the same, after it.
#[test]
fn an_end_that_a_command_overtakes_follows_what_the_command_recorded() {
    let (store, kernel) = kept(|settings| settings);
    let store = FaultyStore::new(store);
    let client = kernel.clone();
    store.before(At::Write, move |store: &MemoryStore| {
        let taken = client.handle_any(store, deposit(30), at(30)).ready();
        assert!(matches!(taken, Ok(Answer::Accepted(_))));
    });
    let ended = asked((&store, &kernel), &asks(7)).expect("ended");
    assert_eq!(end_at(&ended), 3);
    assert_eq!(ends(store.inner()), 1);
}

/// Why (AGG-OVER-001): two who end one stream at once end it once, and both are
/// told the same event.
#[test]
fn two_ends_at_once_leave_one() {
    let (store, kernel) = kept(|settings| settings);
    let store = FaultyStore::new(store);
    let other = kernel.clone();
    store.before(At::Write, move |store: &MemoryStore| {
        asked((store, &other), &asks(8)).expect("ended meanwhile");
    });
    let ended = asked((&store, &kernel), &asks(7)).expect("ended");
    assert_eq!(end_at(&ended), 2);
    assert_eq!(ends(store.inner()), 1);
}

/// Why: a stream on which something is recorded each time it is to end must not
/// hold its caller for ever, and nothing may say that it is over.
#[test]
fn an_end_that_always_loses_the_race_is_given_up() {
    let (store, kernel) = kept(|settings| settings);
    let store = FaultyStore::new(store);
    store.fail(std::iter::repeat_n(Fault::Conflict, 1000));
    let refused = asked((&store, &kernel), &asks(7)).expect_err("given up");
    assert_eq!(refused.key, "ANGZARR_REASON_RETRY_CAP_EXHAUSTED");
    assert_eq!(ends(store.inner()), 0);
}

/// Why (AGG-OVER-001): a state kept in memory reaches to the event before the
/// end. Read from there on, the stream must still say that it is over.
#[test]
fn a_stream_whose_state_is_kept_in_memory_is_found_ended() {
    let cache = crate::StateCache::new(64 * 1024);
    let (store, kernel) = kept(|settings| settings.state_cache(cache.clone()));
    let taken = kernel.handle_any(&store, deposit(30), at(30)).ready();
    assert!(taken.is_ok());
    assert_ne!(cache.held(), 0, "its state is kept");
    asked((&store, &kernel), &asks(7)).expect("ended");
    let refused = kernel.handle_any(&store, deposit(31), at(31)).ready();
    assert_eq!(over(refused), ENDED);
}

/// Why (AGG-OVER-001, C-1722): an ended stream may still be deleted, and says
/// from then on that it was deleted. What was deleted is not ended after it.
#[cfg(feature = "delete")]
#[test]
fn an_ended_stream_is_deleted_and_a_deleted_one_is_not_ended() {
    let (store, kernel) = kept(|settings| settings);
    asked((&store, &kernel), &asks(7)).expect("ended");
    let delete = crate::v1::DeleteStreamRequest {
        stream: Some(cover("account", 1)),
        request_id: Some(Uuid::from_bytes([8; 16])),
        ..Default::default()
    };
    kernel
        .delete_stream(&store, &delete)
        .ready()
        .expect("deleted");
    let left = pages(&store, &cover("account", 1));
    assert_eq!(left.len(), 1, "the mark alone");
    let deleted = "ANGZARR_REASON_STREAM_DELETED";
    let refused = asked((&store, &kernel), &asks(9)).expect_err("deleted");
    assert_eq!(
        (refused.code, &*refused.key),
        (Code::FailedPrecondition, deleted)
    );
    let refused = kernel.handle_any(&store, deposit(31), at(31)).ready();
    assert_eq!(over(refused), deleted);
    assert_eq!(pages(&store, &cover("account", 1)), left);
}
