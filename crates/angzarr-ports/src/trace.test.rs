use std::pin::pin;
use std::task::Waker;

use tracing::info_span;

use super::*;

#[path = "traced.test.rs"]
mod traced;

use traced::Traced;

const PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

fn text(traceparent: &str) -> TraceContext {
    TraceContext {
        traceparent: traceparent.to_string(),
        tracestate: String::new(),
    }
}

/// `call`, polled once.
fn polled<F: Future + Unpin>(mut call: F) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    pin!(&mut call).poll(&mut cx)
}

/// Why (the owner's ruling 588): a trace goes from one program to the next as W3C has
/// it. What is sent under a step must be read, by the same port elsewhere, as that very
/// step, or the trace breaks where a program ends.
#[test]
fn a_step_said_as_text_is_gone_on_from_under_that_very_step() {
    let traced = Traced::new();
    let _on = tracing::dispatcher::set_default(&traced.dispatch());
    let mut from = text(PARENT);
    from.tracestate = "congo=t61rcWkgMzE".to_string();
    let first = info_span!(parent: None, "first");
    OpenTelemetry.go_on(&first, &from);
    let sent = first.in_scope(|| OpenTelemetry.present()).expect("a step");
    assert_eq!(sent.tracestate, from.tracestate, "handed on as it came");
    let second = info_span!(parent: None, "second");
    OpenTelemetry.go_on(&second, &sent);
    drop((first, second));
    let steps = traced.steps();
    assert_eq!(steps[0].trace.to_string(), PARENT[3..35]);
    assert_eq!(steps[0].under.unwrap().to_string(), PARENT[36..52]);
    assert_eq!(steps[1].trace, steps[0].trace);
    assert_eq!(steps[1].under, Some(steps[0].id));
}

/// Why (C-2403): a sender whose trace cannot be read must not have its message
/// refused, nor put it in a trace that nobody can find: the step begins one of its own.
#[test]
fn a_place_that_is_not_valid_begins_a_new_trace() {
    let traced = Traced::new();
    let _on = tracing::dispatcher::set_default(&traced.dispatch());
    let upper = PARENT.to_uppercase();
    let longer = format!("{PARENT}-00");
    let wrong = [
        "",
        "nonsense",
        &upper,
        &longer,
        &PARENT[..52],
        "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
        "00-00000000000000000000000000000000-b7ad6b7169203331-01",
        "00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01",
        "00-0af7651916cd43dd8448eb211c80319-b7ad6b71692033310-01",
    ];
    for wrong in wrong {
        let step = info_span!(parent: None, "step");
        OpenTelemetry.go_on(&step, &text(wrong));
        OpenTelemetry.link(&step, &text(wrong));
    }
    for step in traced.steps() {
        assert_eq!((step.under, step.links), (None, vec![]));
    }
    // A later version may say more behind.
    let step = info_span!(parent: None, "later");
    OpenTelemetry.go_on(&step, &text(&longer.replacen("00", "01", 1)));
    drop(step);
    assert!(traced.named("later")[0].under.is_some());
}

/// Why (ruling 631): each stream of a backfill has a trace of its own, or one of very
/// many events could not be looked at; the link is how an operator finds them.
#[test]
fn a_linked_step_is_the_first_of_its_own_trace() {
    let traced = Traced::new();
    let _on = tracing::dispatcher::set_default(&traced.dispatch());
    let step = info_span!(parent: None, "stream");
    OpenTelemetry.link(&step, &text(PARENT));
    drop(step);
    let step = &traced.steps()[0];
    assert_eq!(step.under, None);
    assert_eq!(step.links[0].to_string(), PARENT[3..35]);
    assert_ne!(step.trace, step.links[0]);
}

/// Why (MANAGE-TRACE-004): with no subscriber there is no step, so nothing is made up
/// to send; and the default sends nothing whatever the subscriber.
#[test]
fn nothing_is_sent_where_nobody_listens() {
    assert_eq!(OpenTelemetry.present(), None);
    let traced = Traced::new();
    let _on = tracing::dispatcher::set_default(&traced.dispatch());
    assert_eq!(OpenTelemetry.present(), None, "outside every step");
    let step = info_span!("step");
    Untraced.go_on(&step, &text(PARENT));
    Untraced.link(&step, &text(PARENT));
    assert_eq!(step.in_scope(|| Untraced.present()), None);
    drop(step);
    let step = &traced.steps()[0];
    assert_eq!((step.under, step.links.len()), (None, 0));
}

/// Why: the two headers go into gRPC metadata and into NATS headers by the same names,
/// and an empty `tracestate` is one that need not be sent.
#[test]
fn the_headers_are_read_as_they_were_written() {
    let mut place = text(PARENT);
    let written: Vec<_> = place.headers().collect();
    assert_eq!(written, [(TRACEPARENT, PARENT)]);
    place.tracestate = "a=b".to_string();
    let written: BTreeMap<_, _> = place.headers().collect();
    let read = TraceContext::of_headers(|name| written.get(name).copied());
    assert_eq!(read, Some(place.clone()));
    let read = TraceContext::of_headers(|name| (name == TRACESTATE).then_some("a=b"));
    assert_eq!(read, None, "no trace is named");
}

/// Why (the owner's ruling 626): an event that is read from the store is handled in the
/// trace of what caused it to be read, the first event that came after it.
#[test]
fn an_event_stands_in_the_first_trace_told_past_it() {
    let trace = |n: u8| Arc::new(text(&n.to_string()));
    let mut causes = Causes::default();
    causes.told(3, trace(3));
    causes.told(5, trace(5));
    let of = |causes: &Causes, sequence| causes.of(sequence).map(|t| t.traceparent.clone());
    assert_eq!(of(&causes, 0).as_deref(), Some("3"));
    assert_eq!(of(&causes, 2).as_deref(), Some("3"));
    assert_eq!(of(&causes, 3).as_deref(), Some("5"));
    assert_eq!(of(&causes, 5), None);
    causes.passed(2);
    assert_eq!(of(&causes, 2).as_deref(), Some("3"));
    causes.passed(3);
    assert_eq!(of(&causes, 0).as_deref(), Some("5"));
    causes.passed(5);
    assert!(causes.is_empty());
}

/// Why: a handler that is away for a day has every commit of a busy stream wait for
/// it. What is kept of their traces must not grow with them, and an event whose own is
/// not kept must not stand in another request's, or whoever looks at that one sees work
/// that is not of it: it is in none, so it begins one.
#[test]
fn past_the_traces_kept_for_a_stream_an_event_is_in_none() {
    let mut causes = Causes::default();
    let told = |causes: &mut Causes, heads: std::ops::Range<u64>| {
        for head in heads {
            causes.told(head, Arc::new(text(&head.to_string())));
        }
    };
    let of = |causes: &Causes, sequence| causes.of(sequence).map(|t| t.traceparent.clone());
    told(&mut causes, 1..1000);
    assert_eq!(causes.by_head.len(), KEPT + 1);
    for sequence in 0..999 {
        let its_own = match sequence < KEPT as u64 {
            true => (sequence + 1).to_string(),
            false => String::new(),
        };
        assert_eq!(of(&causes, sequence), Some(its_own), "{sequence}");
    }
    // There is room again: what was not kept stays so, and what comes is.
    causes.passed(10);
    told(&mut causes, 1000..1003);
    assert_eq!(of(&causes, 500).as_deref(), Some(""));
    assert_eq!(of(&causes, 1001).as_deref(), Some("1002"));
    // Told of twice, on the way through another's.
    let mut others = Causes::default();
    others.add(&causes);
    assert_eq!(others, causes);
}

/// Why: calls of many clients are polled on one thread in turn. The trace that one
/// brought must reach its own first step, whichever poll that is in, and no other
/// call's.
#[test]
fn a_trace_brought_reaches_the_first_step_of_its_own_call() {
    let trace = Arc::new(text(PARENT));
    let mut polls = 0;
    let late = std::future::poll_fn(move |_| {
        polls += 1;
        match polls {
            1 => Poll::Pending,
            _ => Poll::Ready((taken(), taken())),
        }
    });
    let mut call = brought(Some(Arc::clone(&trace)), late);
    assert!(polled(&mut call).is_pending());
    assert_eq!(taken(), None, "not left on the thread");
    assert_eq!(polled(&mut call), Poll::Ready((Some(trace), None)));
}

/// Why: a call that crashes leaves its thread to the next one, which is another
/// client's: its first step would stand in the trace of the call that crashed.
#[test]
fn a_call_that_panics_leaves_its_trace_to_nobody() {
    let trace = Arc::new(text(PARENT));
    let crashes = || within(Some(trace), || panic!("crash"));
    let crashed: Result<(), _> = std::panic::catch_unwind(std::panic::AssertUnwindSafe(crashes));
    assert!(crashed.is_err());
    assert_eq!(taken(), None);
}
