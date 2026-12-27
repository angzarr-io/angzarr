//! A stream's subject: one per stream, reversible, and a valid NATS subject
//! whatever the aggregate or edition holds.

use super::*;

fn cover(aggregate: &str, edition: Option<&str>, root: Option<Vec<u8>>) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: root.map(|value| Uuid {
            value: value.into(),
        }),
        edition: edition.map(str::to_string),
    }
}

/// Why: a delivery names its stream from its subject alone, so every
/// stream, odd names, editions and absent roots included, comes back as it
/// was published.
#[test]
fn a_subject_names_its_stream_back() {
    let streams = [
        cover("player", None, Some(vec![1; 16])),
        cover("player", Some("what-if"), Some(vec![0xab; 16])),
        cover("odd.name *>\u{e9}_~", Some(""), Some(Vec::new())),
        cover("run", Some("_"), None),
    ];
    for stream in streams {
        let subject = of("angzarr", &stream);
        assert_eq!(
            super::stream("angzarr", &subject),
            Some(stream),
            "{subject}"
        );
    }
}

/// Why: NATS splits a subject at `.` and reads `*`, `>` and whitespace as
/// wildcards or separators: an aggregate holding one must not leak into the
/// subject, or one stream's events land on another's subject.
#[test]
fn a_subject_has_four_tokens_of_safe_characters() {
    let subject = of("angzarr", &cover("a.b *>\t", Some("c.d"), Some(vec![7])));
    let tokens: Vec<&str> = subject.split('.').collect();
    assert_eq!(tokens.len(), 4, "{subject}");
    let unsafe_char = |c: char| c == '*' || c == '>' || c.is_whitespace();
    assert!(!subject.contains(unsafe_char), "{subject}");
}

/// Why: main's edition and an edition named "" are different streams to
/// the cover, and an absent root differs from an empty one: neither pair
/// may share a subject.
#[test]
fn absent_and_empty_have_subjects_apart() {
    let main = of("angzarr", &cover("d", None, Some(vec![1])));
    let empty = of("angzarr", &cover("d", Some(""), Some(vec![1])));
    assert_ne!(main, empty);
    let rootless = of("angzarr", &cover("d", None, None));
    let empty_root = of("angzarr", &cover("d", None, Some(Vec::new())));
    assert_ne!(rootless, empty_root);
}

/// Why: a subscription filters its aggregates by `<prefix>.<aggregate>.>`, which
/// must match the aggregate's streams and no other aggregate's, an aggregate that
/// shares a prefix with it included.
#[test]
fn an_aggregate_filter_is_the_aggregate_token_and_the_rest() {
    let filter = of_aggregate("angzarr", "player");
    let base = filter.strip_suffix(".>").expect("a wildcard tail");
    let player = of("angzarr", &cover("player", None, Some(vec![1])));
    let players = of("angzarr", &cover("players", None, Some(vec![1])));
    assert!(player.starts_with(&format!("{base}.")), "{player}");
    assert!(!players.starts_with(&format!("{base}.")), "{players}");
}

/// Why: a message on the stream's subjects that this adapter did not
/// write (another prefix, a token missing or malformed) is no event, and
/// names no stream.
#[test]
fn a_subject_not_ours_names_no_stream() {
    for subject in [
        "other.~d._._",
        "angzarr.~d._",
        "angzarr.~d._._.extra",
        "angzarr.d._._",
        "angzarr.~d._.~0",
        "angzarr.~d_zz._._",
        "angzarr._._._",
    ] {
        assert_eq!(stream("angzarr", subject), None, "{subject}");
    }
}

/// Why: an answer goes nowhere on the command bus, and to every inbox, one whose
/// name begins as the prefix does among them.
#[test]
fn a_subject_is_under_a_prefix_by_its_whole_tokens() {
    assert!(is_under("a.commands", "a.commands.~run._.~01.Handle"));
    assert!(!is_under("a.commands", "a.commands-inbox.1"));
    assert!(!is_under("a.commands", "_INBOX.1"));
}

/// Why: a receiver of one stream listens for each call of the service on it and
/// for no other stream, and the call is the subject's last token alone, so what
/// is before it names the stream.
#[test]
fn a_calls_subject_is_its_streams_and_the_calls_name() {
    let stream = cover("run", None, Some(vec![1]));
    let call = of_call("commands", &stream, "io.test.Service/HandleSync");
    assert_eq!(call, "commands.~run._.~01.HandleSync");
    assert_eq!(
        command_subject("commands", &stream),
        "commands.~run._.~01.*"
    );
}
