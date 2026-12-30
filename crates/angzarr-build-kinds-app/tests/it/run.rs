//! The kinds app run as an application runs: its binary prints each
//! typed refusal's diagnostic, then what its components saw, one line per
//! fact checked.

use std::process::{Command, Output};

/// The app's binary, run to its end.
fn run() -> Output {
    Command::new(env!("CARGO_BIN_EXE_angzarr-build-kinds-app"))
        .output()
        .expect("the app's binary runs")
}

/// `printed`, with what the components printed between two of the app's own
/// lines put in order of component and, within it, of the stream that it was
/// given: order is kept within a stream alone, so a component's lines of one stream
/// stay as they came, and its count of all it has seen goes up from line to line.
fn by_component(printed: &str) -> Vec<String> {
    let component = |line: &str| {
        ["audit refused:", "tally:", "view:"]
            .iter()
            .position(|name| line.starts_with(name))
    };
    let stream = |line: &str| {
        ["from ledger", "from audit"]
            .iter()
            .position(|name| line.contains(name))
    };
    let mut lines: Vec<String> = printed.lines().map(str::to_string).collect();
    lines
        .chunk_by_mut(|a, b| component(a).is_some() && component(b).is_some())
        .for_each(|chunk| {
            chunk.sort_by_key(|line| (component(line), stream(line)));
            counts_go_up(chunk);
        });
    lines
}

/// The counts that `lines` end with, `(1)`, given to them anew in rising order.
fn counts_go_up(lines: &mut [String]) {
    let counted = |line: &String| line.starts_with("view:");
    let mut counts: Vec<String> = (lines.iter().filter(|line| counted(line)))
        .map(|line| line.rsplit(' ').next().unwrap_or_default().to_string())
        .collect();
    counts.sort();
    for (line, count) in lines.iter_mut().filter(|line| counted(line)).zip(counts) {
        let said = line.len() - count.len();
        line.replace_range(said.., &count);
    }
}

/// The generated domain layer of a typed refusal
/// of each field kind and a command refusing several, inputs of several
/// emits, each returning a list, and a projector of two aggregates, with their adapters, built
/// against angzarr-embedded and run: each refusal's code and args, its
/// `Display` the same, as a bug's is (never the code alone), then
/// commands whose events the generated projectors project and a generated
/// policy reacts to, translating a refusal of a command refusing two types
/// as their choice, and a refusal refused under its code's status; then
/// the policy and the tally swapped for ones written by hand, registered by
/// the generated ones' descriptors: the
/// same derived command id, and the tally handed each committed book.
#[test]
fn test_the_kinds_app_refuses_records_and_projects_as_generated() {
    let out = run();
    assert!(
        out.status.success(),
        "the app builds and runs:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        by_component(&String::from_utf8(out.stdout).unwrap()),
        [
            "kinds-v1-postrefused-over-limit reason=OVER_LIMIT small=-1 big=2 count=3 total=4 \
             text=t data=ab01 flag=true ratio=0.5 share=1.5 tone=LOUD limit=9",
            "kinds-v1-postrefused-over-limit reason=OVER_LIMIT small=-1 big=2 count=3 total=4 \
             text=t data=ab01 flag=true ratio=0.5 share=1.5 tone=LOUD limit=9",
            "kinds-bug seen=2 why=\"a b\"",
            "kinds-v1-unreasoned reason=LOUD",
            "kinds-v1-listed ",
            "kinds-v1-elsewhere why=AWAY",
            "kinds-v1-mislabeled reason=LATE",
            // Open: Posted and Noted; the view projects Posted, and Noted
            // sets the policy off, whose RunAudit the view projects too.
            "tally: Posted from ledger",
            "tally: Noted from ledger",
            "view: Posted from ledger (1)",
            "view: Audited from audit (2)",
            "generated policy: 842b6f4bb633525aa42505289c41f3e9",
            // Batch: Noted then Posted, one step each. The audit refuses
            // root 2 with one of RunAudit's two refusal types, and the
            // policy's callback is handed it as their choice, typed.
            "audit refused: Unreasoned(Unreasoned { reason: Loud })",
            "tally: Noted from ledger",
            "tally: Posted from ledger",
            "view: Posted from ledger (3)",
            // RunAudit, the view's other source.
            "view: Audited from audit (4)",
            // Post refuses OVER_LIMIT: the answer's body is the typed
            // refusal (decision 14.95).
            "post refused: /kinds.v1.PostRefused",
            // The policy and the tally swapped for ones written by hand,
            // by the generated ones' descriptors: the same command id, and
            // the tally handed each of the ledger's events as the bus hands
            // it, one at a time.
            "swapped",
            "tally: an event from ledger",
            "tally: an event from ledger",
            "view: Posted from ledger (1)",
            "view: Audited from audit (2)",
            "hand-written policy: 842b6f4bb633525aa42505289c41f3e9",
        ]
    );
}

/// Why: two streams of one projector are handled side by side, so whichever is
/// first is right, and the test above must not tell them apart. Two events of one
/// stream out of their order are wrong, and it must.
#[test]
fn test_only_the_order_between_streams_is_left_open() {
    let ledger_first = by_component("view: Posted from ledger (1)\nview: Audited from audit (2)");
    let audit_first = by_component("view: Audited from audit (1)\nview: Posted from ledger (2)");
    assert_eq!(ledger_first, audit_first);
    let in_order = by_component("tally: Posted from ledger\ntally: Noted from ledger");
    let reversed = by_component("tally: Noted from ledger\ntally: Posted from ledger");
    assert_ne!(in_order, reversed);
}
