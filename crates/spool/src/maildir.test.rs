//! The Maildir: the conformance suite over it, and what is its own: its
//! files, its lock, its syncs, what it sets aside, and how it fails.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use file_system::{Call, Fs, Recording, Rooted};
use prost_types::Any;
use serde_json::json;
use tidemark::MigrateError;

use super::*;
use crate::contract::Bit;
use crate::envelope;
use crate::fixture::{
    any_of, bytes, delivery, names, plant, pool, temp, Faulty, Op, TestClock, DIR, MISSING,
};
use crate::{block_on, AnyJson, Next, Unreadable};

/// The Maildir's built-in test: each create a new queue in a directory of
/// its own under [`DIR`], on one temporary filesystem.
struct MaildirBit {
    fs: Arc<Rooted>,
    clock: Arc<TestClock>,
    made: AtomicUsize,
}

impl MaildirBit {
    fn new() -> MaildirBit {
        MaildirBit {
            fs: temp(),
            clock: TestClock::at(1),
            made: AtomicUsize::new(0),
        }
    }

    fn dir(&self) -> String {
        format!("{DIR}/{}", self.made.load(Ordering::SeqCst))
    }
}

impl Bit for MaildirBit {
    type Q = Maildir<String>;

    fn create(&self, guarantee: Guarantee) -> Result<Maildir<String>, QueueError> {
        self.made.fetch_add(1, Ordering::SeqCst);
        self.open(guarantee)
    }

    fn open(&self, guarantee: Guarantee) -> Result<Maildir<String>, QueueError> {
        Maildir::open(self.fs.clone(), self.dir(), guarantee, self.clock.clone())
    }

    fn clock(&self) -> &TestClock {
        &self.clock
    }

    fn dead(&self) -> Vec<String> {
        let dead = Path::new(&self.dir()).join(DEAD);
        let listed = self.fs.read_dir(&dead).expect("dead/ is there");
        (listed.into_iter())
            .map(|entry| {
                let bytes = self.fs.read(&dead.join(&entry.name)).expect("readable");
                envelope::decode(&envelope::envelopes(), &bytes)
                    .expect("an envelope")
                    .key
            })
            .collect()
    }
}

crate::queue_contract!(MaildirBit::new());

/// The queue at [`DIR`] on `fs`, at-least-once, its clock at 1.
fn queue_on(fs: Arc<dyn Fs>) -> Maildir<String> {
    Maildir::open(fs, DIR, Guarantee::AtLeastOnce, TestClock::at(1)).expect("opened")
}

/// `call`, again until it is not busy, as a host retries on its own clock
/// (here: at once, the thread yielded between tries).
fn retried<T>(mut call: impl FnMut() -> Result<T, QueueError>) -> Result<T, QueueError> {
    loop {
        match call() {
            Err(QueueError::Busy { .. }) => thread::yield_now(),
            done => return done,
        }
    }
}

/// [`queue_on`], its open retried while the queue's lock is busy.
fn retried_queue_on(fs: Arc<dyn Fs>) -> Maildir<String> {
    retried(|| Maildir::open(fs.clone(), DIR, Guarantee::AtLeastOnce, TestClock::at(1)))
        .expect("opened")
}

/// Put `key` (its body `body of key`) in `ordering_key`'s sequence.
fn put(queue: &Maildir<String>, key: &str, ordering_key: Option<&str>) -> u64 {
    block_on(queue.put(key, ordering_key, &format!("body of {key}"))).expect("put")
}

/// What `queue.try_next()` hands, which must be an entry set aside.
fn set_aside(queue: &Maildir<String>) -> Unreadable {
    match block_on(queue.try_next()).expect("no error") {
        Some(Next::Unreadable(unreadable)) => unreadable,
        other => panic!("expected a file set aside, got {other:?}"),
    }
}

/// `name`'s path in `bad/`, as an [`Unreadable`] names it.
fn bad(name: &str) -> String {
    format!("{DIR}/{BAD}/{name}")
}

/// A name of an entry of no ordering key, never delivered.
fn waiting(sequence: u64) -> String {
    crate::name::Name::new(sequence, "").waiting()
}

/// WHY: an entry is ONE file of ONE JSON line, its envelope, in `new/`
/// under its name (the sequence first).
#[test]
fn a_put_lands_exactly_one_json_line_in_new() {
    let fs = temp();
    let clock = TestClock::at(1_765_584_000_123_456_789);
    let queue: Maildir<String> =
        Maildir::open(fs.clone(), DIR, Guarantee::AtLeastOnce, clock).expect("opened");
    assert_eq!(put(&queue, "fact-7", Some("session-a")), 1);
    let name = "00000000000000000001.session-a.0.0";
    assert_eq!(names(&*fs, NEW), [name]);
    assert_eq!(
        String::from_utf8(bytes(&*fs, NEW, name)).expect("UTF-8"),
        "{\"schema_version\":1,\"key\":\"fact-7\",\"ordering_key\":\"session-a\",\"sequence\":1,\
         \"time\":1765584000123456789,\"payload\":\"body of fact-7\"}\n"
    );
    assert_eq!(names(&*fs, TMP), Vec::<String>::new());
}

/// WHY: the guarantee is stamped in the queue's metadata when the queue is
/// created, versioned like an entry; the sequence is a file of its own.
#[test]
fn the_queue_stamps_its_guarantee_when_created() {
    let fs = temp();
    let queue: Maildir<String> =
        Maildir::open(fs.clone(), DIR, Guarantee::AtMostOnce, TestClock::at(1)).expect("opened");
    assert_eq!(
        bytes(&*fs, "", "queue.json"),
        b"{\"schema_version\":1,\"guarantee\":\"at-most-once\"}\n"
    );
    put(&queue, "k", None);
    put(&queue, "j", None);
    assert_eq!(bytes(&*fs, "", "sequence"), b"2");
}

/// WHY: exactly once is refused before anything is touched: no directory,
/// no metadata naming a guarantee the queue cannot keep.
#[test]
fn exactly_once_touches_nothing() {
    let fs = temp();
    assert!(matches!(
        Maildir::<String>::open(fs.clone(), DIR, Guarantee::ExactlyOnce, TestClock::at(1)),
        Err(QueueError::Unsupported { .. })
    ));
    assert!(!fs.exists(Path::new(DIR)).expect("checked"));
}

/// WHY: metadata this build cannot read is refused, never overwritten: a
/// newer build's (both numbers named), or a corrupt file.
#[test]
fn metadata_this_build_cannot_read_is_refused_and_kept() {
    let fs = temp();
    let newer = b"{\"schema_version\":2,\"guarantee\":\"at-most-once\",\"more\":1}\n";
    plant(&*fs, "", "queue.json", newer);
    assert!(matches!(
        Maildir::<String>::open(fs.clone(), DIR, Guarantee::AtMostOnce, TestClock::at(1)),
        Err(QueueError::Meta {
            cause: MigrateError::TooNew {
                found: 2,
                current: 1
            },
            ..
        })
    ));
    assert_eq!(bytes(&*fs, "", "queue.json"), newer);
    plant(&*fs, "", "queue.json", b"{\n");
    assert!(matches!(
        Maildir::<String>::open(fs.clone(), DIR, Guarantee::AtMostOnce, TestClock::at(1)),
        Err(QueueError::MetaCorrupt { .. })
    ));
}

/// WHY: a sequence file that holds no number cannot give the next one:
/// refused, nothing put, never restarted from 1 (which would reorder).
#[test]
fn a_sequence_file_that_holds_no_number_is_refused() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    plant(&*fs, "", "sequence", b"x");
    assert_eq!(
        block_on(queue.put("k", None, &"b".to_string())),
        Err(QueueError::Sequence {
            path: format!("{DIR}/sequence"),
            found: "x".to_string()
        })
    );
    assert_eq!(names(&*fs, NEW), Vec::<String>::new());
}

/// WHY: writers in separate processes (each its own `Maildir`, here on its
/// own thread) all land, each a sequence number of its own: the counter is
/// raised under the queue's lock. A writer that finds it busy retries, as a
/// host does.
#[test]
fn many_writers_all_land_with_unique_sequences() {
    let fs = temp();
    queue_on(fs.clone());
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let fs = fs.clone();
            thread::spawn(move || {
                let queue = retried_queue_on(fs);
                (0..25)
                    .map(|n| {
                        let body = format!("body of w{w}-{n}");
                        retried(|| block_on(queue.put(&format!("w{w}-{n}"), Some("one"), &body)))
                            .expect("put")
                    })
                    .collect::<Vec<u64>>()
            })
        })
        .collect();
    let mut sequences: Vec<u64> = writers
        .into_iter()
        .flat_map(|w| w.join().expect("a writer"))
        .collect();
    sequences.sort_unstable();
    assert_eq!(sequences, (1..=200).collect::<Vec<u64>>());
    assert_eq!(names(&*fs, NEW).len(), 200);
}

/// The lock at `path` on `fs`, held by the test (as another process would
/// hold it) until dropped.
fn hold(fs: &dyn Fs, path: &Path) -> file_lock::Locked {
    file_lock::lock_within(fs, path, Duration::ZERO).expect("the lock is free")
}

/// WHY: spool never waits for a lock, so a host's executor thread never
/// stalls on one. With the queue's lock held elsewhere, an open, a put, a
/// claim and a hold each answer busy, naming the lock, and do nothing;
/// once it is let go, the host's retry goes through.
#[test]
fn a_held_queue_lock_answers_busy_and_nothing_is_done() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    let (token, _) = delivery(block_on(queue.try_next()).expect("no error"));
    put(&queue, "j", Some("other"));
    let lock = Path::new(DIR).join("lock");
    let busy = || QueueError::Busy {
        lock: format!("{DIR}/lock"),
    };
    let held = hold(&*fs, &lock);
    assert!(matches!(
        Maildir::<String>::open(fs.clone(), DIR, Guarantee::AtLeastOnce, TestClock::at(1)),
        Err(e) if e == busy()
    ));
    assert_eq!(
        block_on(queue.put("i", None, &"b".to_string())),
        Err(busy())
    );
    assert!(matches!(block_on(queue.try_next()), Err(e) if e == busy()));
    assert_eq!(
        block_on(queue.settle(token.clone(), Settle::Held { after: None })),
        Err(busy())
    );
    assert_eq!(bytes(&*fs, "", "sequence"), b"2");
    assert_eq!(names(&*fs, NEW), ["00000000000000000002.other.0.0"]);
    assert_eq!(names(&*fs, CUR), [token.name()]);
    drop(held);
    assert_eq!(
        block_on(queue.settle(token, Settle::Held { after: None })),
        Ok(Settled::Held)
    );
    assert_eq!(put(&queue, "i", None), 3);
}

/// WHY: a consumer's liveness lock is tried once like the queue's: held
/// elsewhere at its first claim (another consumer probing it), the claim
/// answers busy, naming it, and claims nothing.
#[test]
fn a_held_liveness_lock_answers_busy_and_nothing_is_claimed() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    let alive = Path::new(DIR).join("consumers").join(&queue.consumer);
    let held = hold(&*fs, &alive);
    assert!(matches!(
        block_on(queue.try_next()),
        Err(QueueError::Busy { lock }) if lock == alive.display().to_string()
    ));
    assert_eq!(names(&*fs, NEW), [waiting(1)]);
    drop(held);
    delivery(block_on(queue.try_next()).expect("no error"));
}

/// WHY: busy is a lock held, and only that: a lock that cannot be taken at
/// all (its path no regular file) is a failure, never something a retry
/// fixes.
#[test]
fn a_lock_that_cannot_be_taken_fails_and_is_not_busy() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    let lock = Path::new(DIR).join("lock");
    fs.remove_file(&lock).expect("removed");
    fs.create_dir_all(&lock, os::Mode::from_bits(0o700))
        .expect("made");
    assert_eq!(
        block_on(queue.put("k", None, &"b".to_string())),
        Err(QueueError::Lock {
            cause: file_lock::LockError::NotRegular {
                path: format!("{DIR}/lock")
            }
        })
    );
}

/// WHY: a spend and a dead letter take no lock, so they never answer busy:
/// only an open, a put, a claim and a hold take the queue's lock.
#[test]
fn a_spend_and_a_dead_letter_take_no_lock() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    put(&queue, "j", Some("other"));
    let (first, _) = delivery(block_on(queue.try_next()).expect("no error"));
    let (second, _) = delivery(block_on(queue.try_next()).expect("no error"));
    let _held = hold(&*fs, &Path::new(DIR).join("lock"));
    assert_eq!(
        block_on(queue.settle(first, Settle::Handled)),
        Ok(Settled::Spent)
    );
    assert_eq!(
        block_on(queue.settle(second, Settle::DeadLettered)),
        Ok(Settled::DeadLettered)
    );
}

/// WHY: a claim is atomic: consumers racing for one entry (each released
/// at once by a barrier, whatever order the scheduler gives, and each
/// retrying while the queue's lock is busy) hand it to exactly one.
#[test]
fn consumers_racing_for_one_entry_exactly_one_wins() {
    let fs = temp();
    put(&queue_on(fs.clone()), "only", None);
    let start = Arc::new(Barrier::new(8));
    let racers: Vec<_> = (0..8)
        .map(|_| {
            let (fs, start) = (fs.clone(), start.clone());
            thread::spawn(move || {
                let queue = retried_queue_on(fs);
                start.wait();
                let won = (retried(|| block_on(queue.try_next())))
                    .expect("no error")
                    .is_some();
                (won, queue)
            })
        })
        .collect();
    let results: Vec<(bool, Maildir<String>)> = racers
        .into_iter()
        .map(|r| r.join().expect("a racer"))
        .collect();
    assert_eq!(results.iter().filter(|(won, _)| *won).count(), 1);
    assert_eq!(names(&*fs, CUR).len(), 1);
}

/// WHY: a put is durable when it returns: the file is synced before it is
/// renamed into `new/`, and `new/` is synced after.
#[test]
fn a_put_syncs_its_file_before_it_lands_and_its_directory_after() {
    let recording = Arc::new(Recording::over(temp()));
    let queue = queue_on(recording.clone());
    put(&queue, "k", None);
    let tmp = Path::new(DIR).join(TMP);
    let new = Path::new(DIR).join(NEW);
    let calls: Vec<Call> = (recording.calls().into_iter())
        .filter(|call| match call {
            Call::Create(p) | Call::SyncFile(p) | Call::SyncDir(p) => {
                p.starts_with(&tmp) || p.starts_with(&new)
            }
            Call::RenameNoreplace { from, .. } => from.starts_with(&tmp),
            _ => false,
        })
        .collect();
    let [Call::Create(created), Call::SyncFile(synced), Call::RenameNoreplace { from, to }, Call::SyncDir(dir)] =
        &calls[..]
    else {
        panic!("expected create, sync, rename, sync: {calls:?}");
    };
    assert!(created.starts_with(&tmp));
    assert_eq!((synced, from), (created, created));
    assert_eq!(to, &new.join(waiting(1)));
    assert_eq!(dir, &new);
}

/// WHY: the host may opt out of the syncs: a put then syncs neither its
/// file nor `new/`.
#[test]
fn an_unsynced_put_syncs_nothing_of_its_entry() {
    let recording = Arc::new(Recording::over(temp()));
    let queue: Maildir<String> = Maildir::open_with(
        recording.clone(),
        DIR,
        Guarantee::AtLeastOnce,
        TestClock::at(1),
        crate::Json,
        Durability::Unsynced,
    )
    .expect("opened");
    put(&queue, "k", None);
    let tmp = Path::new(DIR).join(TMP);
    let new = Path::new(DIR).join(NEW);
    assert!(
        !recording.calls().iter().any(|call| matches!(call,
            Call::SyncFile(p) | Call::SyncDir(p) if p.starts_with(&tmp) || p.starts_with(&new))),
        "{:?}",
        recording.calls()
    );
    assert_eq!(names(&*recording, NEW), [waiting(1)]);
}

/// WHY: `tmp/` is never read: a file a writer left there (it died before
/// the rename) is never delivered.
#[test]
fn a_file_left_in_tmp_is_never_delivered() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    let line = envelope::encode(&envelope::v1::Envelope {
        schema_version: 1,
        key: "k".to_string(),
        ordering_key: None,
        sequence: 1,
        time: 0,
        payload: json!("x"),
    });
    plant(&*fs, TMP, &waiting(1), &line);
    assert!(block_on(queue.try_next()).expect("no error").is_none());
    assert_eq!(names(&*fs, TMP), [waiting(1)]);
}

/// WHY: the queue's files are its owner's alone: directories 0700, files
/// 0600 (the host may hold private messages in it).
#[cfg(unix)]
#[test]
fn the_queue_keeps_its_directories_and_entries_to_its_owner() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    let mode = |path: &Path| {
        fs.metadata(path)
            .expect("there")
            .mode
            .expect("a mode")
            .bits()
            & 0o777
    };
    for sub in [TMP, NEW, CUR, DEAD, BAD] {
        assert_eq!(mode(&Path::new(DIR).join(sub)), 0o700, "{sub}");
    }
    assert_eq!(mode(&Path::new(DIR).join(NEW).join(waiting(1))), 0o600);
}

/// WHY: a claim moves the entry into `cur/` under its claimant's name; a
/// hold moves it back under its sequence, its attempt one more and its
/// `not before`; a dead letter lands in `dead/`.
#[test]
fn an_entrys_name_follows_its_claims_and_settles() {
    let fs = temp();
    let clock = TestClock::at(1_000);
    let queue: Maildir<String> =
        Maildir::open(fs.clone(), DIR, Guarantee::AtLeastOnce, clock).expect("opened");
    put(&queue, "k", Some("a"));
    let (token, _) = delivery(block_on(queue.try_next()).expect("no error"));
    let (name, consumer) = crate::name::Name::parse_claimed(token.name()).expect("a claimed name");
    assert_eq!(name.waiting(), "00000000000000000001.a.0.0");
    assert_eq!(names(&*fs, CUR), [token.name()]);
    assert_eq!(names(&*fs, "consumers"), [consumer]);
    block_on(queue.settle(
        token,
        Settle::Held {
            after: Some(Duration::from_nanos(500)),
        },
    ))
    .expect("held");
    assert_eq!(names(&*fs, NEW), ["00000000000000000001.a.1.1500"]);
    assert_eq!(names(&*fs, CUR), Vec::<String>::new());
}

/// WHY: a dead letter is kept as it was put, in `dead/`.
#[test]
fn a_dead_letter_is_kept_in_dead() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    let written = bytes(&*fs, NEW, &waiting(1));
    let (token, _) = delivery(block_on(queue.try_next()).expect("no error"));
    block_on(queue.settle(token, Settle::DeadLettered)).expect("dead-lettered");
    assert_eq!(names(&*fs, DEAD), [waiting(1)]);
    assert_eq!(bytes(&*fs, DEAD, &waiting(1)), written);
}

/// WHY: a consumer dropped lets its name go (its liveness lock removed),
/// and its claims stay in `cur/`, leftovers for the next claim.
#[test]
fn a_consumer_dropped_removes_its_liveness_lock_and_leaves_its_claims() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    delivery(block_on(queue.try_next()).expect("no error"));
    assert_eq!(names(&*fs, "consumers").len(), 1);
    drop(queue);
    assert_eq!(names(&*fs, "consumers"), Vec::<String>::new());
    assert_eq!(names(&*fs, CUR).len(), 1);
}

/// WHY: a file written by a newer build is not this build's to read nor
/// to delete: moved to `bad/`, kept as it was, and reported naming both
/// versions.
#[test]
fn a_newer_version_is_set_aside_and_kept() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    let line = b"{\"schema_version\":2,\"key\":\"k\",\"newer\":true}\n";
    plant(&*fs, NEW, &waiting(1), line);
    assert_eq!(
        set_aside(&queue),
        Unreadable::Version {
            file: bad(&waiting(1)),
            cause: MigrateError::TooNew {
                found: 2,
                current: 1
            }
        }
    );
    assert_eq!(bytes(&*fs, BAD, &waiting(1)), line);
    assert_eq!(names(&*fs, NEW), Vec::<String>::new());
}

/// Why a planted file is set aside, given where it is now.
type Reason = Box<dyn Fn(String) -> Unreadable>;

/// WHY: every other way a file is no entry of this build's is set aside
/// the same way, each told by its own reason: a name that is no entry's,
/// more than one line, no newline, not JSON, a root that is no object, no
/// version, a version that is no integer, a field the version lacks, a
/// body the codec cannot read.
#[test]
fn every_unreadable_file_is_set_aside_and_kept_with_its_reason() {
    let line = |rest: &str| {
        format!("{{\"schema_version\":1,\"key\":\"k\",\"sequence\":1,\"time\":0,{rest}}}\n")
    };
    let good = line("\"payload\":\"x\"");
    let cases: Vec<(&str, Vec<u8>, Reason)> = vec![
        (
            "notes.txt",
            good.clone().into_bytes(),
            Box::new(|file| Unreadable::Name { file }),
        ),
        (
            "",
            format!("{good}{good}").into_bytes(),
            Box::new(|file| Unreadable::NotOneLine { file }),
        ),
        (
            "",
            good.trim_end().as_bytes().to_vec(),
            Box::new(|file| Unreadable::NotOneLine { file }),
        ),
        (
            "",
            b"[1]\n".to_vec(),
            Box::new(|file| Unreadable::Version {
                file,
                cause: MigrateError::RootNotAMapping,
            }),
        ),
        (
            "",
            b"{\"key\":\"k\"}\n".to_vec(),
            Box::new(|file| Unreadable::Version {
                file,
                cause: MigrateError::TooOld {
                    found: 0,
                    oldest: 1,
                },
            }),
        ),
        (
            "",
            b"{\"schema_version\":\"1\"}\n".to_vec(),
            Box::new(|file| Unreadable::Version {
                file,
                cause: MigrateError::BadVersion {
                    key: "schema_version".to_string(),
                    found: "\"1\"".to_string(),
                },
            }),
        ),
    ];
    for (n, (name, bytes_planted, expected)) in cases.into_iter().enumerate() {
        let fs = temp();
        let queue = queue_on(fs.clone());
        let name = if name.is_empty() {
            waiting(n as u64 + 1)
        } else {
            name.to_string()
        };
        plant(&*fs, NEW, &name, &bytes_planted);
        assert_eq!(set_aside(&queue), expected(bad(&name)), "{name}");
        assert_eq!(bytes(&*fs, BAD, &name), bytes_planted);
    }
    let corrupt = [
        b"{\n".to_vec(),
        line("\"payload\":\"x\",\"extra\":1").into_bytes(),
        line("\"payload\":5").into_bytes(),
    ];
    for (n, planted) in corrupt.into_iter().enumerate() {
        let fs = temp();
        let queue = queue_on(fs.clone());
        plant(&*fs, NEW, &waiting(1), &planted);
        let unreadable = set_aside(&queue);
        match n {
            0 | 1 => assert!(
                matches!(unreadable, Unreadable::Corrupt { .. }),
                "{unreadable:?}"
            ),
            _ => assert!(
                matches!(unreadable, Unreadable::Undecodable { .. }),
                "{unreadable:?}"
            ),
        }
        assert_eq!(unreadable.file(), bad(&waiting(1)));
        assert_eq!(bytes(&*fs, BAD, &waiting(1)), planted);
    }
}

/// WHY: a body of a type the reader's pool lacks cannot be delivered by
/// it: set aside, kept, the type named.
#[test]
fn a_type_the_codec_lacks_is_set_aside_and_kept() {
    let fs = temp();
    let queue: Maildir<Any, AnyJson> = Maildir::open_with(
        fs.clone(),
        DIR,
        Guarantee::AtLeastOnce,
        TestClock::at(1),
        AnyJson::new(pool()).expect("Any"),
        Durability::Synced,
    )
    .expect("opened");
    let line = format!(
        "{{\"schema_version\":1,\"key\":\"k\",\"sequence\":1,\"time\":0,\"payload\":{{\"@type\":\"{MISSING}\"}}}}\n"
    );
    plant(&*fs, NEW, &waiting(1), line.as_bytes());
    match block_on(queue.try_next()).expect("no error") {
        Some(Next::Unreadable(unreadable)) => assert_eq!(
            unreadable,
            Unreadable::UnknownType {
                file: bad(&waiting(1)),
                type_url: MISSING.to_string()
            }
        ),
        other => panic!("expected a file set aside, got {other:?}"),
    }
}

/// WHY: an `Any` body round-trips through a Maildir as proto3 JSON (a
/// well-known type's under `value`), and comes back equal.
#[test]
fn an_any_body_round_trips_through_a_maildir() {
    let fs = temp();
    let queue: Maildir<Any, AnyJson> = Maildir::open_with(
        fs.clone(),
        DIR,
        Guarantee::AtLeastOnce,
        TestClock::at(1),
        AnyJson::new(pool()).expect("Any"),
        Durability::Synced,
    )
    .expect("opened");
    let message = any_of(
        "google.protobuf.Duration",
        &prost_types::Duration {
            seconds: 3,
            nanos: 0,
        },
    );
    block_on(queue.put("k", None, &message)).expect("put");
    let line: serde_json::Value =
        serde_json::from_slice(&bytes(&*fs, NEW, &waiting(1))).expect("JSON");
    assert_eq!(
        line["payload"],
        json!({"@type": "type.googleapis.com/google.protobuf.Duration", "value": "3s"})
    );
    let (_, delivered) = delivery(block_on(queue.try_next()).expect("no error"));
    assert_eq!(delivered.body, message);
}

/// WHY: one bad file must not stop delivery: the claim after it hands the
/// entries after it, of its ordering key too.
#[test]
fn delivery_goes_on_past_a_file_set_aside() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    plant(&*fs, NEW, &waiting(0), b"not json\n");
    assert!(matches!(set_aside(&queue), Unreadable::Corrupt { .. }));
    let (_, after) = delivery(block_on(queue.try_next()).expect("no error"));
    assert_eq!(after.key, "k");
}

/// WHY: a leftover in `cur/` that cannot be read is set aside like a new
/// one (under its name as it was put), never left to block its key.
#[test]
fn an_unreadable_leftover_is_set_aside() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    let leftover = crate::name::Name::new(1, "").claimed("0123456789abcdef0123456789abcdef");
    plant(&*fs, CUR, &leftover, b"not json\n");
    assert!(
        matches!(set_aside(&queue), Unreadable::Corrupt { file, .. } if file == bad(&waiting(1)))
    );
    assert!(block_on(queue.try_next()).expect("no error").is_none());
}

/// WHY: only files are entries: a directory in `new/` is passed over.
#[test]
fn only_files_are_entries() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    fs.create_dir_all(
        &Path::new(DIR).join(NEW).join(waiting(1)),
        os::Mode::from_bits(0o700),
    )
    .expect("made");
    assert!(block_on(queue.try_next()).expect("no error").is_none());
}

/// The queue at [`DIR`] over a [`Faulty`] filesystem, and the faults.
fn faulty() -> (Arc<Faulty>, Maildir<String>) {
    let faulty = Arc::new(Faulty::over(temp()));
    let queue = queue_on(faulty.clone());
    (faulty, queue)
}

/// WHY: a put that fails after it made its file leaves nothing behind: no
/// file in `tmp/`, none in `new/`; the failure names the file.
#[test]
fn a_put_that_fails_leaves_nothing_behind() {
    for (op, under) in [(Op::Create, TMP), (Op::SyncFile, TMP), (Op::Rename, NEW)] {
        let (faulty, queue) = faulty();
        faulty.fail(op, &format!("{DIR}/{under}"));
        assert!(
            matches!(
                block_on(queue.put("k", None, &"b".to_string())),
                Err(QueueError::Write { path, ext_err_txt })
                    if path.starts_with(&format!("{DIR}/{TMP}")) && ext_err_txt == "injected"
            ),
            "{op:?}"
        );
        assert_eq!(names(&*faulty, TMP), Vec::<String>::new(), "{op:?}");
        assert_eq!(names(&*faulty, NEW), Vec::<String>::new(), "{op:?}");
    }
}

/// WHY: an entry whose directory could not be synced has landed; the put
/// reports the sync failed (it may not survive the machine) and the entry
/// is kept.
#[test]
fn a_put_whose_directory_sync_fails_is_reported_and_kept() {
    let (faulty, queue) = faulty();
    faulty.fail(Op::SyncDir, &format!("{DIR}/{NEW}"));
    assert_eq!(
        block_on(queue.put("k", None, &"b".to_string())),
        Err(QueueError::Write {
            path: format!("{DIR}/{NEW}"),
            ext_err_txt: "injected".to_string()
        })
    );
    faulty.heal();
    assert_eq!(names(&*faulty, NEW), [waiting(1)]);
}

/// WHY: a queue whose directories cannot be made is refused when opened,
/// naming the directory.
#[test]
fn a_queue_whose_directory_cannot_be_made_is_refused() {
    let faulty = Arc::new(Faulty::over(temp()));
    faulty.fail(Op::Mkdir, DIR);
    assert!(matches!(
        Maildir::<String>::open(faulty, DIR, Guarantee::AtLeastOnce, TestClock::at(1)),
        Err(QueueError::Dir { ext_err_txt, .. }) if ext_err_txt == "injected"
    ));
}

/// WHY: a claim that cannot list the queue fails, handing nothing.
#[test]
fn a_claim_that_cannot_list_fails() {
    let (faulty, queue) = faulty();
    put(&queue, "k", None);
    faulty.fail(Op::List, &format!("{DIR}/{NEW}"));
    assert!(matches!(
        block_on(queue.try_next()),
        Err(QueueError::List { ext_err_txt, .. }) if ext_err_txt == "injected"
    ));
    faulty.heal();
    assert_eq!(names(&*faulty, NEW), [waiting(1)]);
}

/// WHY: a claim that cannot move its entry fails, and the entry stays
/// waiting, claimed by nobody.
#[test]
fn a_claim_that_cannot_move_its_entry_fails_and_it_stays() {
    let (faulty, queue) = faulty();
    put(&queue, "k", None);
    faulty.fail(Op::Rename, &format!("{DIR}/{CUR}"));
    assert!(matches!(
        block_on(queue.try_next()),
        Err(QueueError::Move { .. })
    ));
    faulty.heal();
    assert_eq!(names(&*faulty, NEW), [waiting(1)]);
    let (_, delivered) = delivery(block_on(queue.try_next()).expect("no error"));
    assert_eq!(delivered.key, "k");
}

/// WHY: a claimed entry that cannot be read fails, and stays claimed (a
/// leftover once its consumer is gone), never lost.
#[test]
fn a_claimed_entry_that_cannot_be_read_fails_and_stays() {
    let (faulty, queue) = faulty();
    put(&queue, "k", None);
    faulty.fail(Op::Read, &format!("{DIR}/{CUR}"));
    assert!(matches!(
        block_on(queue.try_next()),
        Err(QueueError::Read { .. })
    ));
    assert_eq!(names(&*faulty, CUR).len(), 1);
}

/// WHY: a spent entry that cannot be removed fails, and stays claimed:
/// never lost, never handed twice by this consumer.
#[test]
fn a_settle_that_cannot_remove_fails_and_the_entry_stays() {
    let (faulty, queue) = faulty();
    put(&queue, "k", None);
    let (token, _) = delivery(block_on(queue.try_next()).expect("no error"));
    faulty.fail(Op::Remove, &format!("{DIR}/{CUR}"));
    assert!(matches!(
        block_on(queue.settle(token.clone(), Settle::Handled)),
        Err(QueueError::Remove { .. })
    ));
    faulty.heal();
    assert_eq!(names(&*faulty, CUR), [token.name()]);
    assert_eq!(
        block_on(queue.settle(token, Settle::Handled)),
        Ok(Settled::Spent)
    );
}

/// WHY: a hold that cannot move its entry back fails, and the entry stays
/// claimed, its key blocked, until it is settled.
#[test]
fn a_hold_that_cannot_move_back_fails_and_the_entry_stays() {
    let (faulty, queue) = faulty();
    put(&queue, "k", None);
    put(&queue, "j", None);
    let (token, _) = delivery(block_on(queue.try_next()).expect("no error"));
    faulty.fail(Op::Rename, &format!("{DIR}/{NEW}"));
    assert!(matches!(
        block_on(queue.settle(token.clone(), Settle::Held { after: None })),
        Err(QueueError::Move { .. })
    ));
    faulty.heal();
    assert_eq!(names(&*faulty, CUR), [token.name()]);
    assert!(block_on(queue.try_next()).expect("no error").is_none());
}

/// WHY: a put that died mid-write (the process killed between its create
/// in `tmp/` and its rename) leaves a file there that nothing reads and
/// nothing else removes: a sweep removes it, reports it, and touches no
/// entry.
#[test]
fn a_sweep_removes_what_a_crashed_put_left_in_tmp() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    plant(&*fs, TMP, "7.dead", b"half a line");
    plant(&*fs, TMP, "8.dead", b"");
    assert_eq!(
        queue.sweep(),
        Ok(Swept {
            tmp: vec!["7.dead".to_string(), "8.dead".to_string()],
            consumers: Vec::new(),
        })
    );
    assert_eq!(names(&*fs, TMP), Vec::<String>::new());
    assert_eq!(names(&*fs, NEW), [waiting(1)]);
}

/// WHY: a consumer that died (killed, never dropped) leaves its liveness
/// lock file, free; a sweep removes it. A consumer that lives holds its
/// lock, as one in another process does (here the test, or a claiming
/// consumer of this one): kept, and its claim still blocks its key. The
/// dead consumer's claim is no sweep's: it stays a leftover, delivered
/// again.
#[test]
fn a_sweep_removes_the_liveness_locks_of_consumers_gone_and_keeps_the_living() {
    let fs = temp();
    let living = queue_on(fs.clone());
    put(&living, "a1", Some("a"));
    put(&living, "a2", Some("a"));
    put(&living, "b1", Some("b"));
    let (token, _) = delivery(block_on(living.try_next()).expect("no error"));
    let dead = queue_on(fs.clone());
    let (_, claimed) = delivery(block_on(dead.try_next()).expect("no error"));
    assert_eq!(claimed.key, "b1");
    let gone = dead.consumer.clone();
    drop(dead);
    plant(&*fs, "consumers", &gone, b"");
    plant(&*fs, "consumers", "elsewhere", b"");
    let consumers = Path::new(DIR).join("consumers");
    let held = hold(&*fs, &consumers.join("elsewhere"));
    let sweeper = queue_on(fs.clone());
    assert_eq!(
        sweeper.sweep(),
        Ok(Swept {
            tmp: Vec::new(),
            consumers: vec![gone],
        })
    );
    let mut kept = vec![living.consumer.clone(), "elsewhere".to_string()];
    kept.sort();
    assert_eq!(names(&*fs, "consumers"), kept);
    let (_, again) = delivery(block_on(sweeper.try_next()).expect("no error"));
    assert_eq!((again.key.as_str(), again.attempt), ("b1", 1));
    assert!(block_on(sweeper.try_next()).expect("no error").is_none());
    settle_handled(&living, token);
    drop(held);
}

/// Settle `token` handled on `queue`.
fn settle_handled(queue: &Maildir<String>, token: Token) {
    assert_eq!(
        block_on(queue.settle(token, Settle::Handled)),
        Ok(Settled::Spent)
    );
}

/// WHY: a put writes `tmp/` only under the queue's lock, so a sweep that
/// finds the lock held (a put mid-write, as here the test) may be racing
/// one: it answers busy, never waits, and removes nothing.
#[test]
fn a_sweep_with_the_queue_lock_held_is_busy_and_removes_nothing() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    plant(&*fs, TMP, "7.writing", b"half");
    plant(&*fs, "consumers", "gone", b"");
    let held = hold(&*fs, &Path::new(DIR).join("lock"));
    assert_eq!(
        queue.sweep(),
        Err(SweepError {
            swept: Swept::default(),
            cause: Box::new(QueueError::Busy {
                lock: format!("{DIR}/lock"),
            }),
        })
    );
    assert_eq!(names(&*fs, TMP), ["7.writing"]);
    assert_eq!(names(&*fs, "consumers"), ["gone"]);
    drop(held);
    assert_eq!(
        queue.sweep(),
        Ok(Swept {
            tmp: vec!["7.writing".to_string()],
            consumers: vec!["gone".to_string()],
        })
    );
}

/// WHY: a sweep's own consumer is living while it sweeps: its liveness
/// lock is never removed, so its claims never become leftovers.
#[test]
fn a_sweep_keeps_its_own_consumers_liveness_lock() {
    let fs = temp();
    let queue = queue_on(fs.clone());
    put(&queue, "k", None);
    delivery(block_on(queue.try_next()).expect("no error"));
    assert_eq!(queue.sweep(), Ok(Swept::default()));
    assert_eq!(
        names(&*fs, "consumers"),
        std::slice::from_ref(&queue.consumer)
    );
}

/// WHY: a sweep that cannot list or remove fails, naming the path, and is
/// never reported as done; what it removed before the failure is gone, so
/// the failure carries it (here nothing: the first call failed).
#[test]
fn a_sweep_that_cannot_list_or_remove_fails() {
    let (faulty, queue) = faulty();
    plant(&*faulty, TMP, "7.dead", b"");
    faulty.fail(Op::Remove, &format!("{DIR}/{TMP}"));
    assert_eq!(
        queue.sweep(),
        Err(SweepError {
            swept: Swept::default(),
            cause: Box::new(QueueError::Remove {
                path: format!("{DIR}/{TMP}/7.dead"),
                ext_err_txt: "injected".to_string(),
            }),
        })
    );
    faulty.heal();
    queue.sweep().expect("swept");
    plant(&*faulty, "consumers", "gone", b"");
    faulty.fail(Op::Remove, &format!("{DIR}/consumers"));
    assert_eq!(
        queue.sweep(),
        Err(SweepError {
            swept: Swept::default(),
            cause: Box::new(QueueError::Remove {
                path: format!("{DIR}/consumers/gone"),
                ext_err_txt: "injected".to_string(),
            }),
        })
    );
    faulty.heal();
    faulty.fail(Op::List, &format!("{DIR}/consumers"));
    assert!(
        matches!(queue.sweep().map_err(|e| *e.cause), Err(QueueError::List { path, .. }) if path == format!("{DIR}/consumers"))
    );
}

/// WHY: a sweep that fails partway has already removed what it removed: a
/// host told only of the failure could not tell what was cleaned. The
/// failure carries every name removed before it, in `tmp/` and in
/// `consumers/`, and those files are gone; what it did not reach is kept.
#[test]
fn a_sweep_that_fails_partway_reports_what_it_removed() {
    let (faulty, queue) = faulty();
    plant(&*faulty, TMP, "7.dead", b"");
    plant(&*faulty, TMP, "8.dead", b"");
    faulty.fail(Op::Remove, &format!("{DIR}/{TMP}/8.dead"));
    let failed = queue.sweep().expect_err("8.dead cannot be removed");
    assert_eq!(
        failed.swept,
        Swept {
            tmp: vec!["7.dead".to_string()],
            consumers: Vec::new(),
        }
    );
    assert_eq!(names(&*faulty, TMP), ["8.dead"]);
    faulty.heal();
    plant(&*faulty, "consumers", "gone", b"");
    plant(&*faulty, "consumers", "lost", b"");
    faulty.fail(Op::Remove, &format!("{DIR}/consumers/lost"));
    assert_eq!(
        queue.sweep(),
        Err(SweepError {
            swept: Swept {
                tmp: vec!["8.dead".to_string()],
                consumers: vec!["gone".to_string()],
            },
            cause: Box::new(QueueError::Remove {
                path: format!("{DIR}/consumers/lost"),
                ext_err_txt: "injected".to_string(),
            }),
        })
    );
    assert_eq!(names(&*faulty, "consumers"), ["lost"]);
}
