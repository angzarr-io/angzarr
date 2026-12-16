//! The re-fold digest (the store export/import plan, section 5.3.2): each
//! build folds its own store and writes a header, then one line per
//! stream, `{cover, head, state}`, the state in proto3 JSON; the old
//! build's digest and the new build's are compared stream by stream,
//! across the versions' spellings.

use angzarr_ports::angzarr_proto::v1::{Cover, FactOrigin};
use angzarr_ports::angzarr_proto::Any;
use angzarr_ports::{StreamRef, Uuid};
use angzarr_store_transfer::{
    compare_digests, descriptor_pool, write_digest, DigestVerdict, Digested, ExportError,
    ImportError, DIGEST_FORMAT, SCHEMA_VERSION,
};
use prost::Message;
use serde_json::{json, Value};

fn cover(n: u8) -> Cover {
    StreamRef::main("tasks", Uuid::from_bytes([n; 16])).to_cover()
}

/// A state the pool resolves: angzarr's `FactOrigin`, standing in for an
/// app's state.
fn state(id: &str) -> Any {
    Any {
        type_url: "/io.angzarr.v1.FactOrigin".to_string(),
        value: FactOrigin {
            external_id: id.to_string(),
            description: String::new(),
        }
        .encode_to_vec()
        .into(),
    }
}

fn digest(streams: &[Digested]) -> Result<Vec<u8>, ExportError> {
    let pool = descriptor_pool(&[]).unwrap();
    let mut out = Vec::new();
    write_digest(streams, &pool, &mut out)?;
    Ok(out)
}

#[test]
fn a_digest_is_one_line_per_stream_its_state_expanded_and_deterministic() {
    let streams = [
        Digested {
            cover: cover(1),
            head: 3,
            state: Some(state("one")),
        },
        Digested {
            cover: cover(2),
            head: 0,
            state: Some(state("two")),
        },
    ];
    let first = digest(&streams).unwrap();
    assert_eq!(digest(&streams).unwrap(), first, "the same bytes again");
    let lines = lines(&first);
    assert_eq!(
        lines[0],
        json!({"header": {"format": DIGEST_FORMAT, "schema_version": SCHEMA_VERSION}}),
        "it says what it is and its version first"
    );
    let lines = &lines[1..];
    assert_eq!(lines.len(), 2, "one line per stream");
    assert_eq!(lines[0]["cover"]["aggregate"], "tasks");
    assert_eq!(lines[0]["head"], "3");
    assert_eq!(lines[1]["head"], "0");
    assert_eq!(
        lines[0]["state"],
        serde_json::json!({"@type": "/io.angzarr.v1.FactOrigin", "externalId": "one"})
    );
    let keys: Vec<&String> = lines[1].as_object().unwrap().keys().collect();
    assert_eq!(keys, ["cover", "head", "state"]);
}

/// A state of a type the descriptors do not name is refused, naming the
/// stream: a digest that cannot show a state compares nothing.
#[test]
fn a_digest_refuses_a_state_the_pool_cannot_resolve() {
    let streams = [Digested {
        cover: cover(1),
        head: 1,
        state: Some(Any {
            type_url: "/nowhere.v1.State".to_string(),
            value: Default::default(),
        }),
    }];
    match digest(&streams) {
        Err(ExportError::UnresolvedType { row, type_url }) => {
            assert_eq!(row.kind, "state");
            assert_eq!(row.stream, format!("tasks::{}", Uuid::from_bytes([1; 16])));
            assert_eq!(type_url, "/nowhere.v1.State");
        }
        other => panic!("an unresolvable state refused: {other:?}"),
    }
}

/// A stream of an aggregate that takes no snapshot has no state to show (its
/// runtime gives none): its line is its cover and head alone, never a
/// stand-in for a state.
#[test]
fn a_digest_line_of_a_stream_with_no_state_is_its_cover_and_head() {
    let streams = [Digested {
        cover: cover(1),
        head: 2,
        state: None,
    }];
    let line = lines(&digest(&streams).unwrap())[1].clone();
    let keys: Vec<&String> = line.as_object().unwrap().keys().collect();
    assert_eq!(keys, ["cover", "head"]);
    assert_eq!(line["head"], "2");
}

fn lines(file: &[u8]) -> Vec<Value> {
    (std::str::from_utf8(file).unwrap().lines())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn file(lines: &[Value]) -> Vec<u8> {
    lines
        .iter()
        .map(|l| serde_json::to_string(l).unwrap() + "\n")
        .collect::<String>()
        .into_bytes()
}

fn compare(old: &[u8], old_version: u32, new: &[u8]) -> Result<DigestVerdict, ImportError> {
    compare_digests(old, old_version, new, &descriptor_pool(&[]).unwrap())
}

/// `digest`'s stream lines as a digest of version 1 would hold them: no
/// header, each cover's `aggregate` spelled `domain`.
fn as_version_1(digest: &[u8]) -> Vec<u8> {
    let mut old = lines(digest);
    old.remove(0);
    for line in &mut old {
        let cover = line["cover"].as_object_mut().unwrap();
        let aggregate = cover.remove("aggregate").unwrap();
        cover.insert("domain".to_string(), aggregate);
    }
    file(&old)
}

/// WHY: the crossing's fold check: the old build's digest, spelled as its
/// version spelled covers and with no header, compares equal to the new
/// build's, stream by stream, though the bytes differ.
#[test]
fn a_version_1_digest_compares_equal_across_the_cover_rename() {
    let streams = [
        Digested {
            cover: cover(1),
            head: 3,
            state: Some(state("one")),
        },
        Digested {
            cover: cover(2),
            head: 1,
            state: Some(state("two")),
        },
    ];
    let new = digest(&streams).unwrap();
    let old = as_version_1(&new);
    assert_ne!(old, new);
    let verdict = compare(&old, 1, &new).unwrap();
    assert_eq!(verdict.equal, [cover(1), cover(2)]);
    assert!(verdict.all_equal(), "{verdict:?}");
}

/// WHY: a digest must never report equality it did not check: a stream
/// whose state is missing on a side, or of another type, is not compared;
/// one whose head or state differs, or that is on one side only, differs.
#[test]
fn a_digest_reports_what_it_could_not_compare_and_what_differs() {
    let other_type = Any {
        type_url: "/io.angzarr.v1.Diagnostic".to_string(),
        value: Default::default(),
    };
    let old = digest(&[
        Digested {
            cover: cover(1),
            head: 2,
            state: Some(state("a")),
        },
        Digested {
            cover: cover(2),
            head: 2,
            state: Some(state("b")),
        },
        Digested {
            cover: cover(3),
            head: 2,
            state: Some(state("c")),
        },
        Digested {
            cover: cover(4),
            head: 2,
            state: None,
        },
        Digested {
            cover: cover(5),
            head: 2,
            state: Some(state("e")),
        },
    ])
    .unwrap();
    let new = digest(&[
        Digested {
            cover: cover(1),
            head: 3,
            state: Some(state("a")),
        },
        Digested {
            cover: cover(2),
            head: 2,
            state: Some(state("changed")),
        },
        Digested {
            cover: cover(3),
            head: 2,
            state: Some(other_type),
        },
        Digested {
            cover: cover(4),
            head: 2,
            state: Some(state("d")),
        },
        Digested {
            cover: cover(6),
            head: 1,
            state: None,
        },
    ])
    .unwrap();
    let verdict = compare(&old, SCHEMA_VERSION, &new).unwrap();
    assert_eq!(verdict.equal, []);
    assert_eq!(verdict.not_compared, [cover(3), cover(4)]);
    assert_eq!(verdict.differ, [cover(1), cover(2), cover(5), cover(6)]);
    assert!(!verdict.all_equal());
}

/// WHY: a digest of a version this build does not read is refused
/// naming it, never compared as if it were current.
#[test]
fn a_newer_digest_is_refused() {
    let newer = file(&[json!({"header": {"format": DIGEST_FORMAT, "schema_version": 9}})]);
    let current = digest(&[]).unwrap();
    assert!(matches!(
        compare(&newer, 1, &current),
        Err(ImportError::Migrate { line: 1, .. })
    ));
}

/// A digest that cannot be read, as a dropped mount answers.
struct Unreadable;

/// What [`Unreadable`] answers.
const UNREADABLE: &str = "stale file handle";

impl std::io::Read for Unreadable {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other(UNREADABLE))
    }
}

impl std::io::BufRead for Unreadable {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        Err(std::io::Error::other(UNREADABLE))
    }

    fn consume(&mut self, _: usize) {}
}

/// Why: a refusal carries the third party's error text verbatim
/// (`ext_err_txt`, CLAUDE.md): a digest that cannot be read says why, not
/// only the I/O error's kind.
#[test]
fn a_digest_that_cannot_be_read_carries_the_io_errors_text() {
    use coded_diagnostic::{Arg, Diagnostic as _};
    let refused = compare_digests(
        Unreadable,
        SCHEMA_VERSION,
        &b""[..],
        &descriptor_pool(&[]).unwrap(),
    )
    .err();
    let Some(refused) = refused else {
        panic!("an unreadable digest is refused");
    };
    assert_eq!(refused.code(), "angzarr-store-transfer-import-read");
    let text = |name: &str| {
        (refused.args().into_iter()).find_map(|(arg, value)| match value {
            Arg::Str(text) if arg == name => Some(text),
            _ => None,
        })
    };
    assert_eq!(text("kind").as_deref(), Some("Other"));
    assert_eq!(text("ext_err_txt").as_deref(), Some(UNREADABLE));
}
